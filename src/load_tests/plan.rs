//! Load planning graded under each warehouse.

#[cfg(test)]
fn build_plans(
    cfg: &crate::config::Config,
    load: &crate::config::load::LoadSection,
    reports: Vec<rivet_load::facade::type_report::ExportTypeReport>,
) -> anyhow::Result<Vec<crate::load::plan::LoadPlan>> {
    rivet_load::facade::load::plan::build_plans(cfg, load, reports, &crate::targets::targets())
}

fn build_plans_keyed(
    cfg: &crate::config::Config,
    load: &crate::config::load::LoadSection,
    reports: Vec<rivet_load::facade::type_report::ExportTypeReport>,
    keys: &rivet_load::facade::load_settings::RecordedKeys,
    fit: rivet_load::facade::load::plan::SpecFit,
) -> anyhow::Result<Vec<crate::load::plan::LoadPlan>> {
    rivet_load::facade::load::plan::build_plans_keyed(
        cfg,
        load,
        reports,
        keys,
        fit,
        &crate::targets::targets(),
    )
}

fn resolve_keys(
    export: &str,
    load: &crate::config::load::LoadSection,
    recorded: Option<&[String]>,
    specs: &[crate::types::target::TargetColumnSpec],
    fit: rivet_load::facade::load::plan::SpecFit,
) -> anyhow::Result<(Vec<String>, Vec<String>)> {
    rivet_load::facade::load::plan::resolve_keys(
        export,
        load,
        recorded,
        specs,
        fit,
        crate::targets::targets().as_ref(),
    )
}

fn resolve_partition(
    export: &str,
    load: &crate::config::load::LoadSection,
    mode: rivet_load::facade::load_settings::LoadMode,
    specs: &[crate::types::target::TargetColumnSpec],
    fit: rivet_load::facade::load::plan::SpecFit,
) -> anyhow::Result<Option<rivet_load::facade::load::plan::TablePartition>> {
    rivet_load::facade::load::plan::resolve_partition(
        export,
        load,
        mode,
        specs,
        fit,
        crate::targets::targets().as_ref(),
    )
}

fn plan_loads(
    config_path: &str,
    selection: &crate::load::plan::Selection,
) -> anyhow::Result<Vec<crate::load::plan::LoadPlan>> {
    rivet_load::facade::load::plan::plan_loads(config_path, selection, &crate::targets::targets())
}

use rivet_load::facade::load::plan::*;
use rivet_load::facade::load_settings::resolved_deleted_flag;

mod tests {
    use crate::load_tests::plan;
    use crate::load_tests::plan::resolved_deleted_flag;
    use crate::types::target::TargetStatus;
    use rivet_load::facade::load::plan::{
        Clustering, PartitionKey, Selection, SpecFit, TablePartition, base_carries_delete_flag,
        check_spec_fit, fold_lookalike_columns, hourly_partitions_outlive_the_table, list_or_none,
        lookalike_spelling_changes, moving_partition_warning, refuse_renamed_shape_column,
        reject_duplicate_target_tables, resolve_load_prefix, retype_plan, table_load_prefix,
        units_of, warehouse_table_name,
    };

    /// `deleted_flag` decides whether the base carries `__is_deleted`.
    #[test]
    fn deleted_flag_derives_from_the_mode_and_is_overridable_at_every_layer() {
        let cfg = |export_body: &str, section: &str| {
            crate::config::Config::from_yaml(&format!(
                "source:\n  type: mysql\n  url: \"mysql://localhost/test\"\nexports:\n{export_body}\
                 load:\n  target: bigquery\n  project: p\n  dataset: d{section}\n"
            ))
            .unwrap_or_else(|e| panic!("fixture must load: {e:#}"))
        };
        let full = |load: &str| {
            format!(
                "  - name: t\n    table: t\n    mode: full\n    format: parquet\n    \
                 destination: {{ type: gcs, bucket: b, prefix: t/ }}\n{load}"
            )
        };
        let stream = |load: &str| {
            format!(
                "  - name: cdc\n    tables: [orders, customers]\n    mode: cdc\n    format: parquet\n    \
                 cdc: {{ checkpoint: ./c.ckpt }}\n    destination: {{ type: gcs, bucket: b, prefix: cdc/ }}\n{load}"
            )
        };
        let flag = |c: &crate::config::Config, table: Option<&str>| {
            resolved_deleted_flag(c, &c.exports[0], table)
        };

        assert!(
            !flag(&cfg(&full(""), ""), None),
            "a query-based export cannot express a delete, so it must not pay a column for one"
        );
        assert!(
            flag(&cfg(&stream(""), ""), None),
            "a CDC stream expresses deletes, so its base carries the flag by default"
        );

        assert!(
            !flag(&cfg(&stream(""), "\n  deleted_flag: false"), None),
            "`deleted_flag: false` must suppress the flag the CDC mode would have derived"
        );
        assert!(
            flag(&cfg(&full(""), "\n  deleted_flag: true"), None),
            "`deleted_flag: true` must reach a non-CDC export the derivation would have left bare"
        );

        assert!(
            flag(
                &cfg(
                    &full("    load: { deleted_flag: true }\n"),
                    "\n  deleted_flag: false"
                ),
                None
            ),
            "an export's `load:` must win over the shared section"
        );

        let per_table = cfg(
            &stream(
                "    load: { deleted_flag: false, tables: { customers: { deleted_flag: true } } }\n",
            ),
            "",
        );
        assert!(
            !flag(&per_table, Some("orders")),
            "a captured table with no block of its own inherits the export's value"
        );
        assert!(
            flag(&per_table, Some("customers")),
            "`load.tables.customers.deleted_flag` must be the third and last layer applied — \
             the layer a reader that stops at the export's block silently drops"
        );
    }

    /// A schema-qualified source table must not leak its dot into the warehouse address, and two schemas that share a table name must stay apart.
    #[test]
    fn a_schema_qualified_table_folds_instead_of_splitting_the_dataset() {
        assert_eq!(warehouse_table_name("public.orders", "e"), "public_orders");
        assert_ne!(
            warehouse_table_name("public.orders", "e"),
            warehouse_table_name("archive.orders", "e"),
            "two schemas with the same table name must stay DISTINCT in the warehouse — \
             collapsing them is a silent overwrite wearing a bugfix"
        );
        assert_eq!(
            warehouse_table_name("orders", "e"),
            "orders",
            "a bare name is untouched: nothing that works today may change"
        );
    }

    use crate::config::load::{Granularity, HOURLY_LIFETIME_DAYS, LoadSection};
    use crate::load_tests::plan::{
        build_plans, build_plans_keyed, plan_loads, resolve_keys, resolve_partition,
    };
    use crate::types::target::{TargetColumnSpec, TargetType};
    use anyhow::Result;
    use rivet_load::facade::load_settings::{LoadMode, RecordedKeys};

    /// The delete flag is DATA on a base table, so only a layout that HAS a physical base can carry it.
    #[test]
    fn a_base_carries_the_delete_flag_only_when_there_is_a_base_and_it_was_declared() {
        assert!(
            base_carries_delete_flag(true, true),
            "base-and-buffer with the flag declared: the column must exist from the first \
             pass, or the buffer's tombstones have nothing to flip"
        );
        assert!(
            !base_carries_delete_flag(true, false),
            "a base whose export did not declare the flag pays no column for it"
        );
        assert!(
            !base_carries_delete_flag(false, true),
            "log-and-view has no physical base — the flag lives in the changelog, and a \
             view cannot hold a column of its own"
        );
        assert!(!base_carries_delete_flag(false, false));
    }

    /// Folding a whole-table pass into the changelog is the log-and-view answer, where the target name is a view and cannot be overwritten.
    #[test]
    fn resolve_load_prefix_expands_deterministic_tokens_and_refuses_run_specific() {
        use crate::config::{DestinationConfig, DestinationType};
        let dest = |prefix: &str| DestinationConfig {
            destination_type: DestinationType::Gcs,
            bucket: Some("BKT".into()),
            prefix: Some(prefix.into()),
            ..Default::default()
        };

        assert_eq!(
            resolve_load_prefix(&dest("exports/{export}/"), "orders", "BKT").unwrap(),
            "gs://BKT/exports/orders/"
        );
        assert_eq!(
            resolve_load_prefix(&dest("e/{table}/{partition}/"), "orders", "BKT").unwrap(),
            "gs://BKT/e/orders/"
        );
        assert!(resolve_load_prefix(&dest("d/{date}/{export}/"), "orders", "BKT").is_err());

        let err = resolve_load_prefix(&dest("e/{run_id}/"), "orders", "BKT").unwrap_err();
        assert!(
            err.to_string().contains("unresolved placeholder"),
            "a run-specific token must be refused, not silently listed: {err}"
        );
    }

    use crate::types::TypeFidelity;
    use crate::types::target::{BqType, ChType, ExportTarget, SfType, TargetInput};
    use rivet_load::facade::type_report::{ExportTypeReport, TypeReportRow};

    /// A report row as `type_report::collect_report` builds one.
    fn row_from_spec(spec: &TargetColumnSpec) -> TypeReportRow {
        TypeReportRow {
            key_landing: Default::default(),
            column: spec.column_name.clone(),
            source_type: "-".into(),
            rivet_type: "-".into(),
            arrow_type: "-".into(),
            fidelity: TypeFidelity::Exact,
            warnings: vec![],
            target_type: Some(spec.target_type.clone()),
            target_status: Some(spec.status),
            target_note: spec.note.clone(),
            autoload_type: (spec.autoload_type != spec.target_type)
                .then(|| spec.autoload_type.clone()),
            cast_sql: spec.cast_sql.clone(),
        }
    }

    /// A report row with an explicit `target_status` (type irrelevant).
    fn col(name: &str, status: TargetStatus) -> TypeReportRow {
        row_from_spec(&TargetColumnSpec {
            column_name: name.into(),
            target_type: BqType::String.into(),
            autoload_type: BqType::String.into(),
            status,
            note: None,
            cast_sql: None,
            fill: None,
            read_from: None,
        })
    }

    /// A TIMESTAMP column — the shape a `partition.column` needs.
    fn ts_col(name: &str) -> TypeReportRow {
        row_from_spec(&TargetColumnSpec {
            column_name: name.into(),
            target_type: BqType::Timestamp.into(),
            autoload_type: BqType::Timestamp.into(),
            status: TargetStatus::Ok,
            note: None,
            cast_sql: None,
            fill: None,
            read_from: None,
        })
    }

    /// One export's report, as the resolver returns it.
    fn report(export: &str, columns: Vec<TypeReportRow>) -> ExportTypeReport {
        ExportTypeReport {
            export: export.into(),
            table: None,
            columns,
            violations: vec![],
            target_failures: false,
            recovery_sql: None,
        }
    }

    /// One TABLE'S report of a multiplex `tables:` export, as the resolver returns one per captured table (`table.
    fn table_report(export: &str, table: &str, columns: Vec<TypeReportRow>) -> ExportTypeReport {
        ExportTypeReport {
            table: Some(table.into()),
            ..report(export, columns)
        }
    }

    /// Drive the PURE `build_plans` (no `rivet` subprocess) — the deepened core of `plan_loads`.
    #[test]
    fn a_clickhouse_load_plans_over_gcs_s3_and_azure_exports() {
        for (dest, scheme) in [
            ("gcs", "gs"),
            ("s3", "s3"),
            (
                "azure\n      account_name: a\n      account_key_env: K",
                "az",
            ),
        ] {
            let cfg = crate::config::Config::from_yaml(&format!(
                "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\nexports:\n  - name: alpha\n    \
                 table: alpha_tbl\n    mode: full\n    format: parquet\n    destination:\n      \
                 type: {dest}\n      bucket: b1\n      prefix: exports/alpha/\nload:\n  target: clickhouse\n  \
                 url: \"https://ch:8443\"\n  database: d\n  user: u\n  password_env: P\n"
            ))
            .unwrap();
            let load = cfg.load.clone().unwrap();
            let reports = vec![report("alpha", vec![col("id", TargetStatus::Ok)])];
            let plans = build_plans(&cfg, &load, reports).expect("ClickHouse reads this store");
            assert_eq!(plans[0].gcs_prefix, format!("{scheme}://b1/exports/alpha/"));
        }
    }

    #[test]
    fn a_load_block_on_a_non_gcs_destination_is_refused() {
        let cfg = crate::config::Config::from_yaml(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: alpha
    table: alpha_tbl
    mode: full
    format: parquet
    destination:
      type: s3
      bucket: b1
      prefix: exports/alpha/
load:
  target: bigquery
  project: p
  dataset: d
"#,
        )
        .unwrap();
        let load = cfg.load.clone().unwrap();
        let reports = vec![report("alpha", vec![col("id", TargetStatus::Ok)])];
        let err = build_plans(&cfg, &load, reports)
            .expect_err("s3 + load: must refuse at plan time")
            .to_string();
        assert!(
            err.contains("type: s3") && err.contains("load"),
            "must name the mismatch and the block: {err}"
        );
    }

    /// The by-name spec may belong to ANOTHER config's same-named export (a shared state DB, last writer wins).
    #[test]
    fn a_by_name_plan_defers_its_key_fit_to_the_pin_and_still_owes_it() {
        let cfg = crate::config::Config::from_yaml(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: users
    table: users
    mode: incremental
    cursor_column: updated_at
    format: parquet
    destination: { type: gcs, bucket: b, prefix: pa/ }
    load: { pk: [id], cluster_by: [id], partition: { column: created_at, granularity: day } }
load:
  target: bigquery
  project: p
  dataset: d
"#,
        )
        .unwrap();
        let load = cfg.load.clone().unwrap();
        let foreign = || {
            vec![report(
                "users",
                vec![col("_id", TargetStatus::Ok), col("v", TargetStatus::Ok)],
            )]
        };
        let strict = build_plans_keyed(
            &cfg,
            &load,
            foreign(),
            &RecordedKeys::new(),
            SpecFit::Strict,
        )
        .unwrap_err()
        .to_string();
        assert!(strict.contains("primary-key column `id`"), "{strict}");
        let deferred = build_plans_keyed(
            &cfg,
            &load,
            foreign(),
            &RecordedKeys::new(),
            SpecFit::Deferred,
        )
        .expect("deferred: the pin decides")
        .pop()
        .unwrap();
        assert_eq!(deferred.pk, vec!["id".to_string()]);
        assert_eq!(
            deferred.partition, None,
            "a partition column the spec lacks waits for the pin"
        );
        let owed = check_spec_fit(&deferred).unwrap_err().to_string();
        assert!(owed.contains("primary-key column `id`"), "{owed}");
        let own = vec![report(
            "users",
            vec![col("id", TargetStatus::Ok), ts_col("created_at")],
        )];
        let fitted = build_plans_keyed(&cfg, &load, own, &RecordedKeys::new(), SpecFit::Strict)
            .expect("the run's own columns fit")
            .pop()
            .unwrap();
        check_spec_fit(&fitted).expect("nothing owed");

        for name in ["__op", "__pos", "__seq", "__is_deleted"] {
            let mut clashing = fitted.clone();
            clashing.mode = LoadMode::Cdc;
            clashing
                .specs
                .push(crate::load::cdc::flag_spec(&crate::bigquery::BigQuery));
            clashing.specs.last_mut().unwrap().column_name = name.to_string();
            let err = clashing.refused().unwrap_err().to_string();
            assert!(
                err.contains(name) && err.contains("rivet OWNS"),
                "`{name}` must be refused by name: {err}"
            );
            clashing.mode = LoadMode::Full;
            clashing.refused().unwrap_or_else(|e| {
                panic!("a full load overwrites with source columns only — `{name}` is just a column there: {e}")
            });
        }

        let mut enriched = fitted.clone();
        enriched.mode = LoadMode::Cdc;
        enriched
            .specs
            .push(crate::load::cdc::flag_spec(&crate::bigquery::BigQuery));
        enriched.specs.last_mut().unwrap().column_name = crate::enrich::COL_ROW_HASH.to_string();
        enriched
            .refused()
            .expect("`_rivet_row_hash` is rivet's own enrich column, a different namespace");

        for name in ["order items", "a;b", "a`b", "1st"] {
            let mut odd = fitted.clone();
            odd.table = name.to_string();
            assert_eq!(
                code_of(odd.refused()),
                Some("RIVET_LOAD_IDENTIFIER_UNSAFE"),
                "`{name}`"
            );
        }
    }

    /// `check` refuses two columns that differ only by letter case where the load does, and one of them alone passes.
    #[test]
    fn a_shape_with_two_columns_the_warehouse_takes_for_one_is_refused() {
        let cfg: crate::config::Config = serde_json::from_value(serde_json::json!({
            "source": { "type": "postgres", "url": "postgresql://h/db" },
            "exports": [{ "name": "users", "table": "users", "format": "parquet",
                "destination": { "type": "gcs", "bucket": "b", "prefix": "e/{table}" } }]
        }))
        .unwrap();
        for target in crate::targets::tests::every_target() {
            let name = target.name();
            let folds = crate::targets::targets()
                .warehouse_of(&target)
                .same_column("v", "V");
            assert_eq!(folds, name != "clickhouse", "{name}");
            let load: LoadSection = serde_json::from_value(serde_json::json!({
                "target": "bigquery", "project": "p", "dataset": "d"
            }))
            .unwrap();
            let load = LoadSection { target, ..load };
            let said = |names: &[&str]| {
                let columns = names.iter().map(|c| col(c, TargetStatus::Ok)).collect();
                crate::targets::admit_load_shape(
                    &cfg,
                    &load,
                    vec![report("users", columns)],
                    &RecordedKeys::new(),
                )
            };
            said(&["id", "v"]).expect(name);
            let both = said(&["id", "v", "V"]);
            assert_eq!(both.is_err(), folds, "{name}: {both:?}");
            if let Err(e) = both {
                crate::error::assert_coded(&e, "RIVET_LOAD_TARGET_COLLISION", 1);
                let named = "the columns `v` and `V`, which are one column in `users`";
                assert!(e.to_string().contains(named), "{name}: {e}");
                let again = "in a `query:`. If this export has run before, also drop";
                assert!(e.to_string().contains(again), "{name}: {e}");
            }
        }
    }

    /// The reserved `__` vocabulary is one predicate, and it holds all four names.
    #[test]
    fn a_source_column_in_rivets_reserved_namespace_is_refused() {
        use crate::load::cdc::is_reserved_column;
        for owned in ["__op", "__pos", "__seq", "__is_deleted"] {
            assert!(is_reserved_column(owned), "{owned} is rivet's");
        }
        for theirs in [
            "id",
            "is_deleted",
            "op",
            "_op",
            "__opx",
            "_rivet_row_hash",
            "_rivet_exported_at",
        ] {
            assert!(
                !is_reserved_column(theirs),
                "{theirs} belongs to the source (or to the `_rivet_` enrich namespace) \
                 and must stay loadable"
            );
        }
    }

    /// A plan rebuilt from the spec of the run it consumes refuses a reserved source column on a delta mode.
    #[test]
    fn a_plan_pinned_to_its_run_refuses_a_reserved_source_column() {
        use crate::state::{LoadSpec, LoadSpecColumn};
        use crate::types::{RivetType, TypeFidelity};
        let yaml = |mode: &str| {
            let cursor = if mode == "incremental" {
                "cursor_column: id,"
            } else {
                ""
            };
            format!(
                r#"
source: {{ type: postgres, url: "postgresql://localhost/test" }}
exports:
  - {{ name: orders, table: orders, mode: {mode}, {cursor} format: parquet, destination: {{ type: gcs, bucket: b, prefix: o/ }} }}
load: {{ target: bigquery, project: p, dataset: d, pk: [id], cluster_by: none }}
"#
            )
        };
        let column = |name: &str| LoadSpecColumn {
            finer_than_microsecond: false,
            in_read_key: false,
            name: name.into(),
            source_type: "int8".into(),
            rivet_type: RivetType::Int64,
            fidelity: TypeFidelity::Exact,
            nullable: true,
            warnings: Vec::new(),
        };
        let target = crate::types::target::ExportTarget::parse("bigquery").unwrap();
        let pinned = |mode: &str, names: &[&str]| {
            let cfg = crate::config::Config::from_yaml(&yaml(mode)).unwrap();
            let load = cfg.load.clone().unwrap();
            let by_name = build_plans_keyed(
                &cfg,
                &load,
                vec![report("orders", vec![col("id", TargetStatus::Ok)])],
                &RecordedKeys::new(),
                SpecFit::Deferred,
            )
            .unwrap()
            .pop()
            .unwrap();
            let spec = LoadSpec {
                export_name: "orders".into(),
                unit: None,
                columns: names.iter().map(|n| column(n)).collect(),
                primary_key: Some(vec!["id".into()]),
                run_id: Some("orders_run_1".into()),
                origin: "run".into(),
                captured_at: "2026-10-29T00:00:00Z".into(),
            };
            retype_plan(&cfg, &by_name, &spec, target).unwrap()
        };
        for mode in ["incremental", "cdc"] {
            for name in ["__op", "__pos", "__seq", "__is_deleted"] {
                let plan = pinned(mode, &["id", name]);
                let err = plan.refused().unwrap_err();
                assert_eq!(
                    crate::error::error_code(&err),
                    Some("RIVET_LOAD_RESERVED_COLUMN"),
                    "{mode} `{name}`: {err:#}"
                );
                let said = format!("{err:#}");
                assert!(
                    said.contains(&format!("`{name}`")) && said.contains("rivet OWNS"),
                    "{mode} `{name}`: {said}"
                );
            }
            pinned(
                mode,
                &["id", "is_deleted", "op", "__opx", "_rivet_row_hash"],
            )
            .refused()
            .unwrap_or_else(|e| panic!("{mode}: ordinary names stay loadable: {e:#}"));
        }
        for name in ["__op", "__is_deleted"] {
            pinned("full", &["id", name])
                .refused()
                .unwrap_or_else(|e| panic!("full: `{name}` is a plain column there: {e:#}"));
        }
    }

    #[test]
    fn build_plans_matches_by_name_maps_statuses_and_mode() {
        let cfg = crate::config::Config::from_yaml(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: alpha
    table: alpha_tbl
    mode: full
    format: parquet
    destination:
      type: gcs
      bucket: b1
      prefix: exports/alpha/
  - name: beta
    table: beta_tbl
    mode: incremental
    cursor_column: updated_at
    format: parquet
    destination:
      type: gcs
      bucket: b2
      prefix: exports/beta/
load:
  target: bigquery
  project: p
  dataset: d
"#,
        )
        .unwrap();
        let load = cfg.load.clone().unwrap();

        let reports = vec![
            report(
                "beta",
                vec![
                    col("id", TargetStatus::Ok),
                    col("f", TargetStatus::Fail),
                    col("w", TargetStatus::Warn),
                ],
            ),
            report("alpha", vec![col("id", TargetStatus::Ok)]),
        ];

        let plans = build_plans(&cfg, &load, reports).unwrap();
        assert_eq!(plans.len(), 2);

        {
            use crate::state::{LoadSpec, LoadSpecColumn};
            use crate::types::{RivetType, TypeFidelity};
            let alpha = plans.iter().find(|p| p.table == "alpha_tbl").unwrap();
            assert_eq!(
                alpha.pk,
                Vec::<String>::new(),
                "planned with no recorded key"
            );
            let column = |name: &str| LoadSpecColumn {
                finer_than_microsecond: false,
                in_read_key: false,
                name: name.into(),
                source_type: "int8".into(),
                rivet_type: RivetType::Int64,
                fidelity: TypeFidelity::Exact,
                nullable: false,
                warnings: Vec::new(),
            };
            let spec = LoadSpec {
                export_name: "alpha".into(),
                unit: None,
                columns: vec![column("tenant"), column("id")],
                primary_key: Some(vec!["tenant".into(), "id".into()]),
                run_id: Some("alpha_run_7".into()),
                origin: "run".into(),
                captured_at: "2026-09-17T00:00:00Z".into(),
            };
            let target = crate::types::target::ExportTarget::parse("bigquery").unwrap();
            let retyped = retype_plan(&cfg, alpha, &spec, target).unwrap();
            assert_eq!(retyped.table, "alpha_tbl");
            assert_eq!(retyped.gcs_prefix, alpha.gcs_prefix);
            assert_eq!(
                retyped
                    .specs
                    .iter()
                    .map(|s| s.column_name.as_str())
                    .collect::<Vec<_>>(),
                vec!["tenant", "id"],
                "the run's columns, in the run's order"
            );
            assert_eq!(retyped.pk, vec!["tenant".to_string(), "id".to_string()]);
        }

        assert_eq!(
            plans[0].table, "beta_tbl",
            "found beta by name, not position"
        );
        assert_eq!(plans[0].mode, LoadMode::Incremental);
        assert_eq!(plans[0].cursor_column.as_deref(), Some("updated_at"));
        assert_eq!(plans[0].gcs_prefix, "gs://b2/exports/beta/");
        let statuses: Vec<_> = plans[0].specs.iter().map(|s| s.status).collect();
        assert_eq!(
            statuses,
            vec![TargetStatus::Ok, TargetStatus::Fail, TargetStatus::Warn]
        );

        assert_eq!(plans[1].table, "alpha_tbl");
        assert_eq!(plans[1].mode, LoadMode::Full);
        assert_eq!(plans[1].gcs_prefix, "gs://b1/exports/alpha/");
    }

    /// `_rivet_row_hash` is written by rivet at extraction, so it never appears in the source column report.
    #[test]
    fn build_plans_appends_a_spec_for_the_extraction_hash() {
        let yaml = |hash_block: &str| {
            format!(
                "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\n\
                 exports:\n  - name: a\n    table: t\n    mode: full\n    format: parquet\n\
                 \x20   destination:\n      type: gcs\n      bucket: b\n      prefix: p/\n{hash_block}\
                 load:\n  target: bigquery\n  project: p\n  dataset: d\n"
            )
        };
        let reports = || {
            vec![report(
                "a",
                vec![col("id", TargetStatus::Ok), col("status", TargetStatus::Ok)],
            )]
        };

        let without = crate::config::Config::from_yaml(&yaml("")).unwrap();
        let load = without.load.clone().unwrap();
        let plans = build_plans(&without, &load, reports()).unwrap();
        assert_eq!(
            plans[0]
                .specs
                .iter()
                .map(|s| s.column_name.as_str())
                .collect::<Vec<_>>(),
            vec!["id", "status"],
            "no row_hash configured ⇒ no extra column"
        );

        let with = crate::config::Config::from_yaml(&yaml(
            "    meta_columns:\n      row_hash: [id, status]\n",
        ))
        .unwrap();
        let load = with.load.clone().unwrap();
        let plans = build_plans(&with, &load, reports()).unwrap();
        let last = plans[0].specs.last().unwrap();
        assert_eq!(last.column_name, crate::enrich::COL_ROW_HASH);
        assert_eq!(last.target_type, "INT64");
        assert_eq!(last.status, TargetStatus::Ok);

        let both = crate::config::Config::from_yaml(&yaml(
            "    meta_columns:\n      exported_at: true\n      row_hash: true\n",
        ))
        .unwrap();
        let load = both.load.clone().unwrap();
        let plans = build_plans(&both, &load, reports()).unwrap();
        let names: Vec<&str> = plans[0]
            .specs
            .iter()
            .map(|s| s.column_name.as_str())
            .collect();
        assert_eq!(
            names,
            vec![
                "id",
                "status",
                crate::enrich::COL_EXPORTED_AT,
                crate::enrich::COL_ROW_HASH,
            ],
            "every extraction-written meta column needs a spec, in enrich_schema's order"
        );
        let ts = plans[0].specs.iter().rev().nth(1).unwrap();
        assert_eq!(
            ts.column_name,
            crate::enrich::COL_EXPORTED_AT,
            "the timestamp spec sits before the hash spec"
        );
        assert_eq!(
            ts.target_type, "TIMESTAMP",
            "resolved through the per-target resolver, not hardcoded — BigQuery's \
             instant type for a Timestamp(us, UTC)"
        );
    }

    /// A multiplex `tables:` CDC config — the shape `rivet init --mode cdc` emits for a whole schema (#252).
    fn multiplex_cfg() -> crate::config::Config {
        crate::config::Config::from_yaml(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: cdc
    tables: [orders, customers, line_items]
    mode: cdc
    format: parquet
    cdc:
      checkpoint: ./cdc.ckpt
      initial: snapshot
    destination:
      type: gcs
      bucket: b
      prefix: exports/{export}/
load:
  target: bigquery
  project: p
  dataset: d
  pk: [id]
"#,
        )
        .unwrap()
    }

    /// A multiplex `tables:` CDC export is N source tables through ONE export, and `rivet load` must build ONE PLAN PER TABLE (#252).
    #[test]
    fn build_plans_fans_a_multiplex_tables_export_out_to_one_plan_per_table() {
        let cfg = multiplex_cfg();
        let load = cfg.load.clone().unwrap();
        let tables = cfg.exports[0]
            .multiplex_tables()
            .expect("a `mode: cdc` export with `tables:` IS a multiplex")
            .to_vec();
        assert_eq!(tables.len(), 3, "fixture must cross the fan-out threshold");

        let reports: Vec<_> = tables
            .iter()
            .map(|t| table_report("cdc", t, vec![col("id", TargetStatus::Ok)]))
            .collect();
        let plans = build_plans(&cfg, &load, reports).unwrap();

        assert_eq!(
            plans.len(),
            3,
            "one plan per captured table, not one per export"
        );
        assert_eq!(
            plans.iter().map(|p| p.table.as_str()).collect::<Vec<_>>(),
            vec!["orders", "customers", "line_items"],
            "the warehouse table is the SOURCE table, not the export name"
        );
        assert_eq!(
            plans
                .iter()
                .map(|p| p.gcs_prefix.as_str())
                .collect::<Vec<_>>(),
            vec![
                "gs://b/exports/cdc/orders/",
                "gs://b/exports/cdc/customers/",
                "gs://b/exports/cdc/line_items/",
            ],
            "each plan must list ONLY its own table's prefix — a shared base lists \
             every sibling's parts recursively and merges them into one table"
        );
        for p in &plans {
            assert_eq!(p.mode, LoadMode::Cdc);
            assert_eq!(
                p.export_name, "cdc",
                "the plans still address the EXPORT the operator wrote"
            );
            assert_eq!(p.pk, vec!["id"], "the shared `load:` applies to each");
        }
    }

    /// One `load:` on a six-table stream is one partition column, one key, for six tables that do not share a schema.
    #[test]
    fn a_multiplex_export_takes_per_table_load_overrides() {
        let cfg = crate::config::Config::from_yaml(
            r#"
source:
  type: mysql
  url: "mysql://localhost/test"
exports:
  - name: cdc
    tables: [orders, customers, line_items]
    mode: cdc
    format: parquet
    cdc:
      checkpoint: ./cdc.ckpt
      initial: snapshot
    destination:
      type: gcs
      bucket: b
      prefix: cdc/
    load:
      partition: { column: created_at, granularity: day }   # the stream's default
      tables:
        customers: { partition: none }                       # has no created_at
        line_items: { pk: [id, line_no], cluster_by: none }  # a composite key
load:
  target: bigquery
  project: p
  dataset: d
  pk: [id]
"#,
        )
        .unwrap();
        let load = cfg.load.clone().unwrap();
        let reports = vec![
            table_report(
                "cdc",
                "orders",
                vec![col("id", TargetStatus::Ok), ts_col("created_at")],
            ),
            table_report("cdc", "customers", vec![col("id", TargetStatus::Ok)]),
            table_report(
                "cdc",
                "line_items",
                vec![
                    col("id", TargetStatus::Ok),
                    col("line_no", TargetStatus::Ok),
                    ts_col("created_at"),
                ],
            ),
        ];
        let plans = build_plans(&cfg, &load, reports).unwrap();
        let by_table = |t: &str| plans.iter().find(|p| p.table == t).expect(t);

        assert!(
            by_table("orders").partition.is_some(),
            "the stream's default applies"
        );
        assert_eq!(by_table("orders").pk, vec!["id"]);
        assert!(
            by_table("customers").partition.is_none(),
            "`partition: none` on the table clears the stream's default"
        );
        assert_eq!(
            by_table("customers").pk,
            vec!["id"],
            "the rest is inherited"
        );
        assert!(by_table("line_items").partition.is_some());
        assert_eq!(
            by_table("line_items").pk,
            vec!["id", "line_no"],
            "the table's own key over the top-level one"
        );
        assert!(
            matches!(&by_table("line_items").clustering, Clustering::Written(c) if c.is_empty()),
            "the table's `cluster_by: none` is a WRITTEN empty clustering: {:?}",
            by_table("line_items").clustering
        );
        assert!(
            matches!(&by_table("orders").clustering, Clustering::Auto(_)),
            "a table without its own block inherits the default `cluster_by: auto`"
        );
    }

    /// The multiplex sub-prefix rule itself: the table becomes ONE path segment under the resolved base, with both slashes supplied.
    #[test]
    fn table_load_prefix_appends_one_slash_delimited_segment() {
        assert_eq!(
            table_load_prefix("gs://b/exports/cdc/", "orders").unwrap(),
            "gs://b/exports/cdc/orders/"
        );
        assert_eq!(
            table_load_prefix("gs://b/exports/cdc", "orders").unwrap(),
            "gs://b/exports/cdc/orders/"
        );
        assert_eq!(
            table_load_prefix("gs://b/e/", "public.orders").unwrap(),
            "gs://b/e/public.orders/"
        );
    }

    #[test]
    fn build_plans_bails_on_a_report_for_an_unknown_export() {
        let cfg = crate::config::Config::from_yaml(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\n\
             exports:\n  - name: a\n    query: \"SELECT 1\"\n    format: parquet\n    \
             destination:\n      type: gcs\n      bucket: b\n      prefix: p/\nload:\n  \
             target: bigquery\n  project: p\n  dataset: d\n",
        )
        .unwrap();
        let load = cfg.load.clone().unwrap();
        let reports = vec![report("ghost", vec![])];
        let err = build_plans(&cfg, &load, reports).unwrap_err().to_string();
        assert!(err.contains("ghost") && err.contains("not found"), "{err}");
    }

    #[test]
    fn reject_duplicate_target_tables_catches_a_collision() {
        use LoadMode::{Cdc, Full, Incremental};
        assert!(
            reject_duplicate_target_tables(
                warehouse("bigquery"),
                &[("orders", Full), ("events", Full), ("orders", Full)]
            )
            .is_err()
        );
        assert!(
            reject_duplicate_target_tables(
                warehouse("bigquery"),
                &[("orders", Full), ("events", Full)]
            )
            .is_ok()
        );
        assert!(reject_duplicate_target_tables(warehouse("bigquery"), &[]).is_ok());

        let err = reject_duplicate_target_tables(
            warehouse("bigquery"),
            &[("orders", Cdc), ("orders__changes", Full)],
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("orders__changes"), "{err}");
        assert!(
            reject_duplicate_target_tables(
                warehouse("bigquery"),
                &[("orders__changes", Full), ("orders", Incremental)]
            )
            .is_err(),
            "order-independent"
        );
        assert!(
            reject_duplicate_target_tables(
                warehouse("bigquery"),
                &[("orders", Cdc), ("events", Incremental)]
            )
            .is_ok()
        );
    }

    /// The warehouse `target` names, as the binary chooses it.
    fn warehouse(target: &str) -> &'static dyn crate::load::target::Warehouse {
        crate::targets::targets().warehouse_of(&load_with(target, serde_json::json!({})).target)
    }

    /// Two targets that differ only by letter case are one table in Snowflake and two in BigQuery and ClickHouse, also where one is a name the other's load makes beside it.
    #[test]
    fn targets_that_differ_only_by_case_collide_where_the_warehouse_folds_names() {
        use LoadMode::{Cdc, Full, Incremental};
        for (target, folds) in [
            ("bigquery", false),
            ("clickhouse", false),
            ("snowflake", true),
        ] {
            for plans in [
                [("Orders", Full), ("ORDERS", Full)],
                [("Orders", Cdc), ("orders", Incremental)],
                [("orders", Cdc), ("ORDERS__CHANGES", Full)],
                [("ORDERS__CHANGES__merging", Full), ("orders", Incremental)],
            ] {
                let got = reject_duplicate_target_tables(warehouse(target), &plans);
                assert_eq!(got.is_err(), folds, "{target}: {plans:?}: {got:?}");
                if folds {
                    assert_eq!(code_of(got), Some("RIVET_LOAD_TARGET_COLLISION"));
                }
            }
        }
        let told = |a, b| {
            reject_duplicate_target_tables(warehouse("snowflake"), &[(a, Full), (b, Full)])
                .unwrap_err()
                .to_string()
        };
        let by_case = "Snowflake does not tell table names apart by letter case";
        assert!(told("Orders", "ORDERS").contains(by_case));
        assert!(!told("orders", "orders").contains(by_case));
    }

    /// Every name a load creates beside `orders` is reserved in the warehouse that creates it, in every mode, and free in the others.
    #[test]
    fn reject_duplicate_target_tables_reserves_the_staging_name_in_every_mode() {
        use LoadMode::{Cdc, Full, Incremental};
        const LOG: &[LoadMode] = &[Incremental, Cdc];
        type Reserved<'a> = &'a [(&'a str, &'a [LoadMode])];
        let reserved: [(&str, Reserved<'_>); 3] = [
            (
                "bigquery",
                &[
                    ("orders__rivet_staging", &LoadMode::ALL),
                    ("orders__changes__staging", LOG),
                    ("orders__changes__merging", LOG),
                ],
            ),
            ("snowflake", &[("orders__changes__merging", LOG)]),
            ("clickhouse", &[("orders__rivet_swap", &LoadMode::ALL)]),
        ];
        let every_name = [
            "orders__rivet_staging",
            "orders__changes__staging",
            "orders__changes__merging",
            "orders__rivet_swap",
        ];
        for (target, names) in reserved {
            for name in every_name {
                for mode in LoadMode::ALL {
                    let taken = names.iter().any(|(n, m)| *n == name && m.contains(&mode));
                    for plans in [
                        [("orders", mode), (name, Full)],
                        [(name, Full), ("orders", mode)],
                    ] {
                        let got = reject_duplicate_target_tables(warehouse(target), &plans);
                        let case = format!("{target} {mode:?} {plans:?}: {got:?}");
                        assert_eq!(got.is_err(), taken, "{case}");
                        assert!(got.err().is_none_or(|e| e.to_string().contains(name)));
                    }
                }
            }
            assert!(
                reject_duplicate_target_tables(
                    warehouse(target),
                    &[("orders", Full), ("events__rivet_staging", Full)]
                )
                .is_ok()
            );
        }
    }

    #[test]
    fn resolve_load_prefix_refuses_day_specific_date_in_the_base() {
        let dest = |p: &str| crate::config::DestinationConfig {
            prefix: Some(p.to_string()),
            ..Default::default()
        };
        let err = resolve_load_prefix(&dest("exports/{date}/{export}/"), "orders", "bkt")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("{date}") && err.contains("load base"),
            "must refuse a day-specific date base: {err}"
        );
        assert!(resolve_load_prefix(&dest("exports/{export}/"), "orders", "bkt").is_ok());
        assert!(
            resolve_load_prefix(
                &dest("exports/{export}/{partition}/{date}/"),
                "orders",
                "bkt"
            )
            .is_ok()
        );
    }

    /// The report row IS the resolver's spec, split across optional fields.
    #[test]
    fn build_plans_carries_the_resolvers_whole_spec_not_a_two_field_subset() {
        let cfg = crate::config::Config::from_yaml(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\n\
             exports:\n  - name: a\n    table: t\n    mode: full\n    format: parquet\n    \
             destination:\n      type: gcs\n      bucket: b\n      prefix: p/\nload:\n  \
             target: bigquery\n  project: p\n  dataset: d\n",
        )
        .unwrap();
        let load = cfg.load.clone().unwrap();

        let resolved = ExportTarget::BigQuery.resolve_column(TargetInput {
            column_name: "payload",
            rivet_type: &crate::types::RivetType::Json,
            arrow_type: None,
            fidelity: TypeFidelity::Exact,
            declared_json: false,
        });
        assert_ne!(
            resolved.autoload_type, resolved.target_type,
            "fixture must be a column whose autoload DIVERGES"
        );
        assert!(
            resolved.cast_sql.is_some() && resolved.note.is_some(),
            "fixture must carry the recovery hint + note the old mirror dropped"
        );

        let plans = build_plans(
            &cfg,
            &load,
            vec![report("a", vec![row_from_spec(&resolved)])],
        )
        .unwrap();
        let got = &plans[0].specs[0];
        assert_eq!(got.column_name, resolved.column_name);
        assert_eq!(got.target_type, resolved.target_type);
        assert_eq!(
            got.autoload_type, resolved.autoload_type,
            "the autoload type must survive the report round-trip (it was `String::new()`)"
        );
        assert_eq!(got.status, resolved.status);
        assert_eq!(
            got.note, resolved.note,
            "the resolver's note must reach the plan (it was `None`)"
        );
        assert_eq!(
            got.cast_sql, resolved.cast_sql,
            "the L5 recovery hint must reach the plan (it was `None`)"
        );

        let plain = ExportTarget::BigQuery.resolve_column(TargetInput {
            column_name: "id",
            rivet_type: &crate::types::RivetType::Int64,
            arrow_type: None,
            fidelity: TypeFidelity::Exact,
            declared_json: false,
        });
        assert_eq!(plain.autoload_type, plain.target_type, "fixture premise");
        let plans =
            build_plans(&cfg, &load, vec![report("a", vec![row_from_spec(&plain)])]).unwrap();
        assert_eq!(plans[0].specs[0].autoload_type, plain.target_type);
    }

    /// A column the resolver could not type must be NAMED, never defaulted.
    #[test]
    fn build_plans_refuses_a_column_the_resolver_did_not_type() {
        let cfg = crate::config::Config::from_yaml(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\n\
             exports:\n  - name: a\n    table: t\n    mode: full\n    format: parquet\n    \
             destination:\n      type: gcs\n      bucket: b\n      prefix: p/\nload:\n  \
             target: bigquery\n  project: p\n  dataset: d\n",
        )
        .unwrap();
        let load = cfg.load.clone().unwrap();
        let mut untyped = col("mystery", TargetStatus::Ok);
        untyped.target_type = None;
        untyped.target_status = None;
        let err = build_plans(&cfg, &load, vec![report("a", vec![untyped])])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("mystery") && err.contains("bigquery"),
            "must name the column and the target, not guess a status: {err}"
        );
    }

    /// Write `yaml` to a temp file and hand back the dir (kept alive) + path.
    fn cfg_file(yaml: &str) -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml");
        std::fs::write(&path, yaml).unwrap();
        let s = path.to_string_lossy().to_string();
        (dir, s)
    }

    /// A source URL nothing can be listening on — port 1 refuses instantly.
    const CLOSED_SOURCE: &str = "postgresql://u:p@127.0.0.1:1/db";

    /// The config-level `load:` gates run BEFORE the state DB is read.
    #[test]
    fn plan_loads_gates_the_load_block_before_any_source_io() {
        let (_dir, path) = cfg_file(&format!(
            "source:\n  type: postgres\n  url: \"{CLOSED_SOURCE}\"\n\
             exports:\n  - name: a\n    table: t\n    mode: full\n    format: parquet\n    \
             destination:\n      type: gcs\n      bucket: b\n      prefix: p/\n"
        ));
        let err = plan_loads(&path, &Selection::default()).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_LOAD_BLOCK_MISSING", 1);
        let err = err.to_string();
        assert!(
            err.contains("no top-level `load:` block"),
            "the config gate must answer first, before the source is dialled: {err}"
        );

        let (_dir, path) = cfg_file(&format!(
            "source:\n  type: postgres\n  url: \"{CLOSED_SOURCE}\"\n\
             exports:\n  - name: a\n    table: t\n    mode: full\n    format: parquet\n    \
             destination:\n      type: gcs\n      bucket: b\n      prefix: p/\nload:\n  \
             target: bigquery\n  project: p\n  dataset: d\n  gc_orphan: true\n"
        ));
        let err = format!(
            "{:#}",
            plan_loads(&path, &Selection::default()).unwrap_err()
        );
        assert!(err.contains("gc_orphan"), "{err}");
    }

    fn orders_on_a_closed_source() -> (tempfile::TempDir, String) {
        cfg_file(&format!(
            "source:\n  type: postgres\n  url: \"{CLOSED_SOURCE}\"\n\
             exports:\n  - name: orders\n    table: t\n    mode: full\n    format: parquet\n    \
             destination:\n      type: gcs\n      bucket: b\n      prefix: p/\nload:\n  \
             target: bigquery\n  project: p\n  dataset: d\n"
        ))
    }

    /// A Mongo CDC table loads keyed exactly when the `_id` guards consider it keyed, for every spelling of `pk`, and by the type of each `_id` too where its run delivered it.
    #[test]
    fn a_mongo_cdc_load_is_keyed_exactly_where_the_id_type_guards_see_a_key() {
        use crate::types::{RivetType, TypeFidelity};
        for (pk, keyed) in [
            ("", true),
            (", pk: auto", true),
            (", pk: [_id]", true),
            (", pk: none", false),
        ] {
            let (_dir, path) = cfg_file(&format!(
                "source:\n  type: mongo\n  url: \"mongodb://u@127.0.0.1:1/app?serverSelectionTimeoutMS=300\"\n\
                 exports:\n  - name: orders\n    table: orders\n    mode: cdc\n    format: parquet\n    \
                 cdc:\n      checkpoint: ./o.ckpt\n    destination: {{ type: gcs, bucket: b, prefix: p/ }}\n\
                 load: {{ target: clickhouse, url: \"http://127.0.0.1:1\", database: d, user: u, password_env: P{pk} }}\n"
            ));
            let col = |name: &str, native: &str| crate::state::LoadSpecColumn {
                finer_than_microsecond: false,
                in_read_key: false,
                name: name.into(),
                source_type: native.into(),
                rivet_type: RivetType::String,
                fidelity: TypeFidelity::Exact,
                nullable: false,
                warnings: Vec::new(),
            };
            let plans_over = |columns: &[crate::state::LoadSpecColumn], key: &[&str], run| {
                let key: Vec<String> = key.iter().map(ToString::to_string).collect();
                let state = crate::state::StateStore::open(&path).unwrap();
                let specs = state.load_specs();
                specs
                    .record_load_spec("orders", None, "", columns, Some(&key), run)
                    .unwrap();
                plan_loads(&path, &Selection::default()).unwrap()
            };
            let (id, document) = (col("_id", "mixed"), col("document", "document"));
            let id_type = col("_id_type", &crate::types::key_type_native("_id"));
            let plans = plans_over(&[id.clone(), document.clone()], &["_id"], "run_1");
            let cfg = crate::config::Config::load(&path).unwrap();
            let guarded =
                crate::source::mongo::id_types::keyed_tables(&cfg, &cfg.exports[0]).len() == 1;
            assert_eq!(!plans[0].pk.is_empty(), keyed, "plan pk{pk}");
            assert_eq!(guarded, keyed, "guard pk{pk}");
            let typed = ["_id", "_id_type"];
            let plans = plans_over(&[id, id_type, document], &typed, "run_2");
            let want = if keyed { &typed[..] } else { &[] };
            assert_eq!(plans[0].pk, want, "typed plan pk{pk}");
        }
    }

    /// A load of one export refuses to write over the table an unselected export loads into, and takes the harmless selections.
    #[test]
    fn a_load_of_one_export_never_writes_over_the_table_of_another() {
        const CH: &str = "target: clickhouse, url: \"http://127.0.0.1:1\", database: d, user: u, password_env: P";
        const SF: &str = "target: snowflake, account: a, user: u, private_key_path: k, warehouse: w, database: d, schema: s, storage_integration: i";
        use crate::types::{RivetType, TypeFidelity};
        let destination =
            "format: parquet, destination: { type: gcs, bucket: b, prefix: \"p/{export}/\" }";
        let id = crate::state::LoadSpecColumn {
            finer_than_microsecond: false,
            in_read_key: false,
            name: "id".into(),
            source_type: "bigint".into(),
            rivet_type: RivetType::Int64,
            fidelity: TypeFidelity::Exact,
            nullable: false,
            warnings: Vec::new(),
        };
        for (load, mode, other, selected, refused) in [
            (CH, "mode: full", "table: orders__rivet_swap", "a", true),
            (CH, "mode: full", "table: orders.__rivet_swap", "a", false),
            (CH, "mode: full", "table: orders__rivet_swap", "b", false),
            (CH, "mode: full", "table: orders__changes", "a", false),
            (CH, "mode: full", "table: orders", "a", false),
            (
                CH,
                "mode: incremental, cursor_column: id",
                "table: orders__changes",
                "a",
                true,
            ),
            (
                CH,
                "mode: full",
                "mode: cdc, cdc: { checkpoint: ./c }, tables: [x, orders__rivet_swap]",
                "a",
                true,
            ),
            (CH, "mode: full", "table: ORDERS", "a", false),
            (SF, "mode: full", "table: orders", "a", false),
            (SF, "mode: full", "table: ORDERS", "a", true),
            (SF, "mode: full", "table: ORDERS", "b", true),
            (SF, "mode: full", "table: events", "a", false),
            (
                SF,
                "mode: incremental, cursor_column: id",
                "table: Orders__Changes",
                "a",
                true,
            ),
            (
                SF,
                "mode: full",
                "mode: cdc, cdc: { checkpoint: ./c, initial: snapshot }, tables: [x, Orders]",
                "a",
                true,
            ),
        ] {
            let (_dir, path) = cfg_file(&format!(
                "source: {{ type: postgres, url: \"postgresql://u@127.0.0.1:1/x\" }}\nexports:\n  \
                 - {{ name: a, table: orders, {mode}, {destination} }}\n  \
                 - {{ name: b, {other}, {destination} }}\nload: {{ {load} }}\n"
            ));
            let state = crate::state::StateStore::open(&path).unwrap();
            for export in ["a", "b"] {
                state
                    .load_specs()
                    .record_load_spec(
                        export,
                        None,
                        "",
                        std::slice::from_ref(&id),
                        Some(&["id".to_string()]),
                        "run_1",
                    )
                    .unwrap();
            }
            let selection = Selection {
                export: Some(selected.into()),
                table: None,
            };
            let got = plan_loads(&path, &selection).map(|p| p.len());
            let case = format!("{load}, {mode}, {other}, -e {selected}: {got:?}");
            match got {
                Ok(n) => assert!(!refused && n == 1, "{case}"),
                Err(e) => assert!(
                    refused && code_of::<()>(Err(e)) == Some("RIVET_LOAD_TARGET_COLLISION"),
                    "{case}"
                ),
            }
        }
    }

    /// The load plans from the state DB a run recorded and never dials the source.
    #[test]
    fn plan_loads_types_columns_from_the_state_db_with_the_source_unreachable() {
        use crate::types::{RivetType, TypeFidelity};
        let (_dir, path) = orders_on_a_closed_source();
        let col = |name: &str, rivet_type| crate::state::LoadSpecColumn {
            finer_than_microsecond: false,
            in_read_key: false,
            name: name.into(),
            source_type: "native".into(),
            rivet_type,
            fidelity: TypeFidelity::Exact,
            nullable: false,
            warnings: Vec::new(),
        };
        crate::state::StateStore::open(&path)
            .unwrap()
            .load_specs()
            .record_load_spec(
                "orders",
                None,
                "",
                &[
                    col("id", RivetType::Int64),
                    col(
                        "amount",
                        RivetType::Decimal {
                            precision: 12,
                            scale: 2,
                        },
                    ),
                ],
                Some(&["id".to_string()]),
                "run_1",
            )
            .unwrap();

        let plans = plan_loads(&path, &Selection::default()).unwrap();
        assert_eq!(plans.len(), 1);
        let specs: Vec<(&str, String)> = plans[0]
            .specs
            .iter()
            .map(|s| (s.column_name.as_str(), s.target_type.to_string()))
            .collect();
        assert_eq!(specs.len(), 2, "{specs:?}");
        assert_eq!(specs[0], ("id", "INT64".to_string()));
        assert_eq!(specs[1].0, "amount");
        assert!(specs[1].1.starts_with("NUMERIC"), "{specs:?}");
        assert_eq!(plans[0].pk, vec!["id"], "pk: auto is the recorded key");
        assert_eq!(
            plans[0].clustering,
            Clustering::Auto(vec!["id".into()]),
            "cluster_by: auto is the key, and stays auto"
        );
    }

    /// A load host without the source's variable reads the one spec a run recorded on this state (state v38 keys it by source).
    #[test]
    fn a_load_without_the_source_variable_reads_the_only_spec_and_refuses_two() {
        use crate::types::{RivetType, TypeFidelity};
        let var = "RIVET_TEST_LOAD_SPEC_SOURCE_NEVER_SET";
        let (_dir, path) = cfg_file(&format!(
            "source:\n  type: postgres\n  url_env: {var}\n\
             exports:\n  - name: orders\n    table: t\n    mode: full\n    format: parquet\n    \
             destination:\n      type: gcs\n      bucket: b\n      prefix: p/\nload:\n  \
             target: bigquery\n  project: p\n  dataset: d\n"
        ));
        let col = crate::state::LoadSpecColumn {
            finer_than_microsecond: false,
            in_read_key: false,
            name: "id".into(),
            source_type: "native".into(),
            rivet_type: RivetType::Int64,
            fidelity: TypeFidelity::Exact,
            nullable: false,
            warnings: Vec::new(),
        };
        let state = crate::state::StateStore::open(&path).unwrap();
        let record = |source: &str| {
            state
                .load_specs()
                .record_load_spec(
                    "orders",
                    None,
                    source,
                    std::slice::from_ref(&col),
                    None,
                    "run_1",
                )
                .unwrap()
        };
        record("postgres://h:5432/db");
        let plans = plan_loads(&path, &Selection::default()).unwrap();
        assert_eq!(plans[0].specs.len(), 1, "the run's spec types the load");
        assert_eq!(plans[0].source_key, "postgres://h:5432/db");
        record("postgres://other:5432/db");
        let err = plan_loads(&path, &Selection::default()).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_SPEC_SOURCE_UNRESOLVED"),
            "{err:#}"
        );
        assert_eq!(crate::error::classify_exit(&err), 1);
    }

    /// With nothing recorded the load refuses, naming the export and the command that records it.
    #[test]
    fn plan_loads_without_a_recorded_spec_names_the_run_that_records_it() {
        let (_dir, path) = orders_on_a_closed_source();
        let err = format!(
            "{:#}",
            plan_loads(&path, &Selection::default()).unwrap_err()
        );
        assert!(
            err.contains("orders") && err.contains("rivet run"),
            "the refusal must name the export and `rivet run`: {err}"
        );
        assert!(
            !err.contains("resolving column types"),
            "the source must not be dialled: {err}"
        );
    }

    fn typed(name: &str, ty: impl Into<TargetType>) -> TargetColumnSpec {
        let ty = ty.into();
        TargetColumnSpec {
            column_name: name.into(),
            target_type: ty.clone(),
            autoload_type: ty,
            status: TargetStatus::Ok,
            note: None,
            cast_sql: None,
            fill: None,
            read_from: None,
        }
    }

    fn lookalike_cfg(cluster: &str) -> crate::config::Config {
        crate::config::Config::from_yaml(&format!(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: purchases
    table: purchases
    mode: full
    format: parquet
    destination: {{ type: gcs, bucket: b, prefix: pa/ }}
load:
  target: bigquery
  project: p
  dataset: d
  cluster_by: {cluster}
"#
        ))
        .unwrap()
    }

    #[test]
    fn a_cyrillic_lookalike_column_and_key_plan_under_their_latin_names() {
        let reports = || {
            vec![report(
                "purchases",
                vec![
                    col("\u{456}d", TargetStatus::Ok),
                    col("\u{441}omment", TargetStatus::Ok),
                ],
            )]
        };
        let mut keys = RecordedKeys::new();
        keys.insert(("purchases".into(), None), vec!["\u{456}d".into()]);
        let auto = lookalike_cfg("auto");
        let auto_plan = build_plans_keyed(
            &auto,
            auto.load.as_ref().unwrap(),
            reports(),
            &keys,
            SpecFit::Strict,
        )
        .expect("an automatic clustering leaves the renamed key out instead of refusing")
        .pop()
        .unwrap();
        assert!(
            auto_plan.clustering.columns().is_empty(),
            "{:?}",
            auto_plan.clustering
        );
        assert!(
            auto_plan
                .rename_warnings
                .iter()
                .any(|w| w.contains("`id` is left out of the automatic clustering")),
            "{:?}",
            auto_plan.rename_warnings
        );
        let written = lookalike_cfg("[id]");
        let err = build_plans_keyed(
            &written,
            written.load.as_ref().unwrap(),
            reports(),
            &keys,
            SpecFit::Strict,
        )
        .expect("a refusal is the table's own, never the whole config's")
        .pop()
        .unwrap()
        .refused()
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("`id` partitions or clusters"),
            "a WRITTEN clustering on the renamed key is still refused: {err}"
        );
        let cfg = lookalike_cfg("none");
        let plan = build_plans_keyed(
            &cfg,
            cfg.load.as_ref().unwrap(),
            reports(),
            &keys,
            SpecFit::Strict,
        )
        .unwrap()
        .pop()
        .unwrap();
        let names: Vec<&str> = plan.specs.iter().map(|s| s.column_name.as_str()).collect();
        assert!(names.starts_with(&["id", "comment"]), "{names:?}");
        assert!(
            plan.rename_warnings[1]
                .contains("loads as `comment`. Fix it at the source once every run already exported is loaded: ALTER TABLE"),
            "{:?}",
            plan.rename_warnings
        );
        assert_eq!(
            plan.file_column_names()[..2],
            ["\u{456}d".to_string(), "\u{441}omment".to_string()],
            "the drift check compares the Parquet's own names"
        );
        assert_eq!(
            plan.renames,
            vec![
                ("\u{456}d".to_string(), "id".to_string()),
                ("\u{441}omment".to_string(), "comment".to_string())
            ]
        );
        assert_eq!(
            plan.pk,
            vec!["id".to_string()],
            "the recorded key folds with its column"
        );
    }

    /// An incremental table whose cursor lands as text, or whose primary key collapses below a microsecond, is refused alone on every load target.
    #[test]
    fn a_key_column_landing_inexactly_refuses_its_own_table_on_every_target() {
        use crate::source::key_landing::KeyLanding;
        let loads = [
            "{ target: bigquery, project: p, dataset: d, pk: [id], cluster_by: none }",
            "{ target: snowflake, account: a, user: u, private_key_path: /k.p8, storage_integration: i, database: d, schema: s, warehouse: w, pk: [id], cluster_by: none }",
            "{ target: clickhouse, url: \"https://h:8443\", database: d, user: u, password_env: X, pk: [id] }",
        ];
        let yaml = |load: &str, mode: &str| {
            let cursor = if mode == "incremental" {
                "cursor_column: ver,"
            } else {
                ""
            };
            format!(
                r#"
source: {{ type: oracle, url: "oracle://u:p@h:1521/svc" }}
exports:
  - {{ name: lands, table: lands, mode: {mode}, {cursor} format: parquet, destination: {{ type: gcs, bucket: b, prefix: l/ }} }}
  - {{ name: fine, table: fine, mode: {mode}, {cursor} format: parquet, destination: {{ type: gcs, bucket: b, prefix: f/ }} }}
load: {load}
"#
            )
        };
        let landing = |name: &str, how: KeyLanding| {
            let mut c = col(name, TargetStatus::Ok);
            c.key_landing = how;
            c
        };
        for load in loads {
            for mode in ["incremental", "full"] {
                let cfg = crate::config::Config::from_yaml(&yaml(load, mode)).unwrap();
                let plans = build_plans(
                    &cfg,
                    cfg.load.as_ref().unwrap(),
                    vec![
                        report(
                            "lands",
                            vec![
                                landing("id", KeyLanding::Exact),
                                landing("ver", KeyLanding::NumberAsText),
                            ],
                        ),
                        report(
                            "fine",
                            vec![
                                landing("id", KeyLanding::Exact),
                                landing("ver", KeyLanding::Exact),
                            ],
                        ),
                    ],
                )
                .expect("one table's refusal must not abort the others' load");
                if mode == "full" {
                    plans[0].refused().expect("full orders by no cursor");
                } else {
                    let err = plans[0].refused().unwrap_err();
                    assert_eq!(
                        crate::error::error_code(&err),
                        Some("RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT"),
                        "{load}: {err:#}"
                    );
                    assert!(
                        format!("{err:#}")
                            .starts_with("export `lands`: the incremental load orders")
                            && format!("{err:#}").contains(
                                "by cursor column `ver`, a `-` in the source that lands as text"
                            ),
                        "{err:#}"
                    );
                }
                plans[1].refused().expect("the exact table still loads");
            }
        }
    }

    #[test]
    fn a_table_refused_at_plan_time_fails_alone() {
        let cfg = crate::config::Config::from_yaml(
            r#"
source: { type: postgres, url: "postgresql://localhost/test" }
exports:
  - { name: clash, table: clash, mode: full, format: parquet, destination: { type: gcs, bucket: b, prefix: c/ } }
  - { name: fine, table: fine, mode: full, format: parquet, destination: { type: gcs, bucket: b, prefix: f/ } }
load: { target: bigquery, project: p, dataset: d, cluster_by: none }
"#,
        )
        .unwrap();
        let reports = vec![
            report(
                "clash",
                vec![
                    col("comment", TargetStatus::Ok),
                    col("\u{441}omment", TargetStatus::Ok),
                ],
            ),
            report("fine", vec![col("id", TargetStatus::Ok)]),
        ];
        let plans = build_plans(&cfg, cfg.load.as_ref().unwrap(), reports)
            .expect("one table's refusal must not abort the others' load");
        assert!(
            plans[0].refused().is_err(),
            "the colliding fold refuses its own table"
        );
        assert!(plans[1].refused().is_ok(), "the other table still loads");
    }

    #[test]
    fn a_lookalike_fold_that_collides_or_targets_snowflake_is_refused() {
        let mut clash = vec![spec_named("comment"), spec_named("\u{441}omment")];
        let err = fold_lookalike_columns("e", warehouse_of("bigquery"), &mut clash, no_action)
            .unwrap_err()
            .to_string();
        assert!(err.contains("another column already is"), "{err}");

        let mut one = vec![spec_named("\u{441}omment")];
        let err = fold_lookalike_columns("e", warehouse_of("snowflake"), &mut one, no_action)
            .unwrap_err()
            .to_string();
        assert!(err.contains("only a BigQuery load renames them"), "{err}");

        let mut plain = vec![spec_named("comment")];
        assert!(
            fold_lookalike_columns("e", warehouse_of("snowflake"), &mut plain, no_action)
                .unwrap()
                .0
                .is_empty(),
            "a load with nothing to rename is untouched on every target"
        );
    }

    #[test]
    fn a_config_written_cursor_and_key_fold_with_their_columns() {
        let cfg = crate::config::Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://localhost/test\" }\n\
             exports:\n\
             \x20 - name: purchases\n\
             \x20   query: \"SELECT 1\"\n\
             \x20   mode: incremental\n\
             \x20   cursor_column: \"upd\u{430}ted_at\"\n\
             \x20   format: parquet\n\
             \x20   destination: { type: gcs, bucket: b, prefix: pa/ }\n\
             \x20   load: { pk: [\"\u{456}d\"], cluster_by: none }\n\
             load: { target: bigquery, project: p, dataset: d }\n",
        )
        .unwrap();
        let reports = vec![report(
            "purchases",
            vec![
                col("\u{456}d", TargetStatus::Ok),
                ts_col("upd\u{430}ted_at"),
            ],
        )];
        let plan = build_plans(&cfg, cfg.load.as_ref().unwrap(), reports)
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(plan.cursor_column.as_deref(), Some("updated_at"));
        assert_eq!(plan.pk, vec!["id".to_string()]);
        assert!(
            plan.rename_warnings.iter().any(|w| w.ends_with(
                "— and rename it in the export's `cursor_column:` in the same edit, or the next \
                 `rivet run` fails"
            )),
            "{:?}",
            plan.rename_warnings
        );
    }

    /// A SQL Server rename in a plan's warning carries the recovery of a re-enabled capture.
    #[test]
    fn a_planned_sql_server_rename_names_the_checkpoint_recovery() {
        let cfg = crate::config::Config::from_yaml(
            "source: { type: mssql, url: \"sqlserver://localhost/test\" }\n\
             exports:\n\
             \x20 - name: purchases\n\
             \x20   table: dbo.purchases\n\
             \x20   mode: full\n\
             \x20   format: parquet\n\
             \x20   destination: { type: gcs, bucket: b, prefix: pa/ }\n\
             load: { target: bigquery, project: p, dataset: d }\n",
        )
        .unwrap();
        let reports = vec![report(
            "purchases",
            vec![col("\u{441}omment", TargetStatus::Ok)],
        )];
        let plan = build_plans(&cfg, cfg.load.as_ref().unwrap(), reports)
            .unwrap()
            .pop()
            .unwrap();
        assert!(
            plan.rename_warnings.iter().any(|w| {
                w.contains("EXEC sp_rename N'[dbo].[purchases].[\u{441}omment]', N'comment'")
                    && w.contains(crate::source::cdc::checkpoint_identity::RECOVER)
            }),
            "{:?}",
            plan.rename_warnings
        );
    }

    #[test]
    fn a_column_two_runs_spell_differently_is_named_in_either_direction() {
        let cyr = "\u{441}ity";
        assert_eq!(
            lookalike_spelling_changes(&["id", "city"], &["id", cyr]),
            vec![(cyr.to_string(), "city".to_string())],
            "renamed at the source after the older run"
        );
        assert_eq!(
            lookalike_spelling_changes(&["id", cyr], &["id", "city"]),
            vec![("city".to_string(), cyr.to_string())],
            "the other way round: the pinned run carries the look-alike"
        );
        assert!(lookalike_spelling_changes(&["id", "city"], &["id", "city"]).is_empty());
        assert_eq!(
            lookalike_spelling_changes(&["City"], &[cyr]),
            vec![(cyr.to_string(), "City".to_string())],
            "BigQuery matches case-blind, so a case change on top of the fold still loads NULL"
        );
        assert!(
            lookalike_spelling_changes(&["City"], &["city"]).is_empty(),
            "a case-only change BigQuery matches anyway is not a respelling"
        );
        assert!(
            lookalike_spelling_changes(&["id", "city", "added"], &["id", "dropped"]).is_empty(),
            "an added or dropped column is drift, not a respelling"
        );
    }

    fn no_action(_: &str, _: &str) -> String {
        String::new()
    }

    #[test]
    fn the_warning_names_the_rename_to_run_on_each_source() {
        use crate::config::SourceType;
        use crate::config::capability::EngineCapabilities as _;
        let act = |src: SourceType, table| {
            src.rename_column_remedy(
                table,
                "\u{441}omment",
                "comment",
                crate::source::cdc::checkpoint_identity::RECOVER,
            )
        };
        assert_eq!(
            act(SourceType::Mysql, Some("shop.purchases")),
            "ALTER TABLE `shop`.`purchases` RENAME COLUMN `\u{441}omment` TO `comment`; (MySQL \
             8.0.3+; on 5.7: ALTER TABLE `shop`.`purchases` CHANGE `\u{441}omment` `comment` \
             <its full column definition>;)"
        );
        assert_eq!(
            act(SourceType::Postgres, Some("purchases")),
            "ALTER TABLE \"purchases\" RENAME COLUMN \"\u{441}omment\" TO \"comment\";"
        );
        assert_eq!(
            act(SourceType::Mssql, Some("dbo.purchases")),
            format!(
                "EXEC sp_rename N'[dbo].[purchases].[\u{441}omment]', N'comment', N'COLUMN'; (on a \
                 table enabled for change data capture: let `rivet run` drain the stream first \
                 — disabling the capture instance drops its change table — then rename and \
                 re-enable. {})",
                crate::source::cdc::checkpoint_identity::RECOVER
            )
        );
        assert_eq!(
            act(SourceType::Mongo, Some("purchases")),
            "db.getCollection(\"purchases\").updateMany({}, {$rename: {\"\u{441}omment\": \"comment\"}})"
        );
        assert_eq!(
            act(SourceType::Mysql, None),
            "alias it in the export's query: `\u{441}omment` AS comment"
        );
    }

    #[test]
    fn a_renamed_column_may_not_partition_or_cluster_the_table() {
        let renames = vec![("\u{441}reated".to_string(), "created".to_string())];
        let err = refuse_renamed_shape_column("e", &renames, None, &cols(&["created"]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("`created` partitions or clusters"), "{err}");
        assert!(refuse_renamed_shape_column("e", &renames, None, &cols(&["id"])).is_ok());
    }

    fn spec_named(name: &str) -> TargetColumnSpec {
        TargetColumnSpec {
            column_name: name.into(),
            target_type: BqType::String.into(),
            autoload_type: BqType::String.into(),
            status: TargetStatus::Ok,
            note: None,
            cast_sql: None,
            fill: None,
            read_from: None,
        }
    }

    /// The warehouse a `load:` block names as `target`.
    fn warehouse_of(target: &str) -> &'static dyn crate::load::target::Warehouse {
        crate::targets::targets().warehouse_of(&load_with(target, serde_json::json!({})).target)
    }

    fn load_with(target: &str, extra: serde_json::Value) -> LoadSection {
        let mut v = match target {
            "snowflake" => serde_json::json!({
                "target": "snowflake", "account": "a", "user": "u", "private_key_path": "/k.p8",
                "warehouse": "w",
                "database": "d", "schema": "s", "storage_integration": "i"
            }),
            "clickhouse" => serde_json::json!({
                "target": "clickhouse", "url": "https://ch:8443", "database": "d",
                "user": "u", "password_env": "P"
            }),
            _ => serde_json::json!({ "target": "bigquery", "project": "p", "dataset": "d" }),
        };
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(v).unwrap()
    }

    fn cols(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    #[test]
    fn auto_keys_come_from_the_recorded_key_and_skip_unclusterable_columns() {
        let specs = [
            typed("tenant", BqType::Int64),
            typed("score", BqType::Float64),
            typed("id", BqType::String),
        ];
        let recorded = cols(&["tenant", "score", "id"]);
        let (pk, cluster) = resolve_keys(
            "e",
            &load_with("bigquery", serde_json::json!({})),
            Some(&recorded),
            &specs,
            SpecFit::Strict,
        )
        .unwrap();
        assert_eq!(pk, recorded);
        assert_eq!(cluster, cols(&["tenant", "id"]));
    }

    #[test]
    fn auto_clustering_keeps_the_first_four_key_columns_only_on_bigquery() {
        let names = ["a", "b", "c", "d", "e"];
        let specs: Vec<_> = names.iter().map(|n| typed(n, BqType::Int64)).collect();
        let resolve = |target| {
            resolve_keys(
                "e",
                &load_with(target, serde_json::json!({})),
                Some(&cols(&names)),
                &specs,
                SpecFit::Strict,
            )
            .unwrap()
            .1
        };
        assert_eq!(resolve("bigquery"), cols(&["a", "b", "c", "d"]));
        assert_eq!(resolve("snowflake"), cols(&names));
    }

    #[test]
    fn explicit_clustering_is_refused_when_bigquery_cannot_hold_it() {
        let specs = [typed("id", BqType::Int64), typed("score", BqType::Float64)];
        let err = |extra| {
            resolve_keys(
                "e",
                &load_with("bigquery", extra),
                None,
                &specs,
                SpecFit::Strict,
            )
            .unwrap_err()
            .to_string()
        };
        let e = err(serde_json::json!({ "cluster_by": ["score"] }));
        assert!(e.contains("cannot cluster on `score` (FLOAT64)"), "{e}");
        let e = err(serde_json::json!({ "cluster_by": ["nope"] }));
        assert!(e.contains("`nope` is not a column"), "{e}");
        let e = err(serde_json::json!({ "cluster_by": ["id", "id", "id", "id", "id"] }));
        assert!(e.contains("at most 4"), "{e}");
    }

    /// Snowflake takes no semi-structured clustering key: a written one is refused, an automatic one is left out.
    #[test]
    fn a_semi_structured_column_is_no_clustering_key_where_the_warehouse_takes_none() {
        for (held, name) in [(SfType::Variant, "VARIANT"), (SfType::Array, "ARRAY")] {
            let specs = [typed("id", SfType::Integer), typed("doc", held)];
            let resolve = |extra, recorded: &[&str]| {
                resolve_keys(
                    "e",
                    &load_with("snowflake", extra),
                    Some(&cols(recorded)),
                    &specs,
                    SpecFit::Strict,
                )
            };
            let e = resolve(serde_json::json!({ "cluster_by": ["id", "doc"] }), &["id"])
                .unwrap_err()
                .to_string();
            assert!(
                e.contains(&format!("cannot cluster on `doc` ({name})")),
                "{e}"
            );
            let (_, auto) = resolve(serde_json::json!({}), &["id", "doc"]).unwrap();
            assert_eq!(auto, cols(&["id"]));
        }
        for clusters in [SfType::Binary, SfType::Float, SfType::Time, SfType::Text] {
            let specs = [typed("id", clusters)];
            let load = load_with("snowflake", serde_json::json!({ "cluster_by": ["id"] }));
            assert!(resolve_keys("e", &load, None, &specs, SpecFit::Strict).is_ok());
        }
    }

    /// A key column the export does not project cannot partition the dedup view.
    #[test]
    fn resolve_keys_refuses_a_pk_column_the_export_does_not_have() {
        let specs = [typed("id", BqType::Int64), typed("v", BqType::String)];
        let e = resolve_keys(
            "e",
            &load_with("bigquery", serde_json::json!({ "pk": ["idd"] })),
            None,
            &specs,
            SpecFit::Strict,
        )
        .unwrap_err()
        .to_string();
        assert!(
            e.contains("primary-key column `idd` is not a column"),
            "{e}"
        );
        assert!(e.contains("fix `pk`"), "{e}");
        let e = resolve_keys(
            "e",
            &load_with("bigquery", serde_json::json!({})),
            Some(&cols(&["id", "missing"])),
            &specs,
            SpecFit::Strict,
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("`missing` is not a column"), "{e}");
        assert!(e.contains("`rivet run` recorded it"), "{e}");
    }

    #[test]
    fn an_explicit_pk_wins_over_the_recorded_key_and_none_clusters_nothing() {
        let specs = [typed("id", BqType::Int64), typed("ext", BqType::Int64)];
        let recorded = cols(&["id"]);
        let resolve = |extra| {
            resolve_keys(
                "e",
                &load_with("bigquery", extra),
                Some(&recorded),
                &specs,
                SpecFit::Strict,
            )
            .unwrap()
        };
        assert_eq!(
            resolve(serde_json::json!({ "pk": ["ext"] })),
            (cols(&["ext"]), cols(&["ext"]))
        );
        assert_eq!(
            resolve(serde_json::json!({ "pk": ["ext"], "cluster_by": "none" })),
            (cols(&["ext"]), vec![])
        );
    }

    #[test]
    fn auto_without_a_recorded_key_resolves_to_no_key() {
        let (pk, cluster) = resolve_keys(
            "e",
            &load_with("bigquery", serde_json::json!({})),
            None,
            &[typed("id", BqType::Int64)],
            SpecFit::Strict,
        )
        .unwrap();
        assert!(pk.is_empty() && cluster.is_empty());
    }

    fn resolve_bq(
        block: serde_json::Value,
        specs: &[TargetColumnSpec],
    ) -> Result<Option<TablePartition>> {
        resolve_partition(
            "e",
            &load_with("bigquery", serde_json::json!({ "partition": block })),
            LoadMode::Full,
            specs,
            SpecFit::Strict,
        )
    }

    #[test]
    fn bigquery_partition_expressions_follow_the_column_type() {
        let specs = [
            typed("ts", BqType::Timestamp),
            typed("dt", BqType::DateTime),
            typed("d", BqType::Date),
            typed("n", BqType::Int64),
            typed("v", BqType::String),
        ];
        let expr = |block: serde_json::Value| resolve_bq(block, &specs).unwrap().unwrap().expr;
        let col = |c: &str, g: &str| serde_json::json!({ "column": c, "granularity": g });
        assert_eq!(expr(col("ts", "hour")), "TIMESTAMP_TRUNC(`ts`, HOUR)");
        assert_eq!(expr(col("ts", "day")), "TIMESTAMP_TRUNC(`ts`, DAY)");
        assert_eq!(expr(col("ts", "month")), "TIMESTAMP_TRUNC(`ts`, MONTH)");
        assert_eq!(expr(col("ts", "year")), "TIMESTAMP_TRUNC(`ts`, YEAR)");
        assert_eq!(expr(col("dt", "hour")), "DATETIME_TRUNC(`dt`, HOUR)");
        assert_eq!(expr(col("dt", "day")), "DATETIME_TRUNC(`dt`, DAY)");
        assert_eq!(expr(col("dt", "month")), "DATETIME_TRUNC(`dt`, MONTH)");
        assert_eq!(expr(col("dt", "year")), "DATETIME_TRUNC(`dt`, YEAR)");
        assert_eq!(expr(col("d", "day")), "`d`");
        assert_eq!(expr(col("d", "month")), "DATE_TRUNC(`d`, MONTH)");
        assert_eq!(expr(col("d", "year")), "DATE_TRUNC(`d`, YEAR)");
        assert_eq!(
            expr(
                serde_json::json!({ "range": { "column": "n", "start": 0, "end": 100, "interval": 5 } })
            ),
            "RANGE_BUCKET(`n`, GENERATE_ARRAY(0, 100, 5))"
        );
        assert_eq!(
            expr(serde_json::json!({ "ingestion": "hour" })),
            "TIMESTAMP_TRUNC(_PARTITIONTIME, HOUR)"
        );
        assert_eq!(
            expr(serde_json::json!({ "ingestion": "day" })),
            "_PARTITIONDATE"
        );
        assert_eq!(
            expr(serde_json::json!({ "ingestion": "month" })),
            "TIMESTAMP_TRUNC(_PARTITIONTIME, MONTH)"
        );
        assert_eq!(
            expr(serde_json::json!({ "ingestion": "year" })),
            "TIMESTAMP_TRUNC(_PARTITIONTIME, YEAR)"
        );

        let key = resolve_bq(col("ts", "day"), &specs).unwrap().unwrap().key;
        assert_eq!(
            key,
            PartitionKey::Time {
                column: Some("ts".into()),
                granularity: Granularity::Day
            }
        );
        assert_eq!(
            resolve_bq(serde_json::json!({ "ingestion": "day" }), &specs)
                .unwrap()
                .unwrap()
                .key,
            PartitionKey::Time {
                column: None,
                granularity: Granularity::Day
            }
        );
    }

    #[test]
    fn bigquery_partition_refuses_a_form_the_column_type_cannot_take() {
        let specs = [
            typed("ts", BqType::Timestamp),
            typed("d", BqType::Date),
            typed("v", BqType::String),
            typed("n", BqType::Int64),
        ];
        let err = |block: serde_json::Value| resolve_bq(block, &specs).unwrap_err().to_string();
        let e = err(serde_json::json!({ "column": "d", "granularity": "hour" }));
        assert!(e.contains("`d` is a DATE, which has no hours"), "{e}");
        let e = err(serde_json::json!({ "column": "v" }));
        assert!(e.contains("cannot partition on `v` (STRING)"), "{e}");
        let e = err(serde_json::json!({ "column": "n" }));
        assert!(e.contains("cannot partition on `n` (INT64)"), "{e}");
        let e = err(serde_json::json!({ "column": "nope" }));
        assert!(e.contains("`nope` is not a column of the export"), "{e}");
        let e = err(
            serde_json::json!({ "range": { "column": "ts", "start": 0, "end": 10, "interval": 1 } }),
        );
        assert!(
            e.contains("`range` partitions an INT64 column, and `ts` is TIMESTAMP"),
            "{e}"
        );
        let e = err(serde_json::json!({ "column": "d) FROM x; --" }));
        assert!(e.contains("not a plain SQL identifier"), "{e}");
    }

    /// Every granularity maps to an expression exact over Date32/DateTime64's whole range (`toDate` and `toStartOfHour` wrap outside 1970-2106, measured on 24.8.14).
    #[test]
    fn clickhouse_partitions_a_date_column_in_every_mode_and_refuses_bigquery_only_forms() {
        let specs = [
            typed("ts", ChType::DateTime64(6, Some("UTC".into()))),
            typed("naive", ChType::DateTime64(6, None)),
            typed("d", ChType::Date32),
            typed("n", ChType::Int64),
        ];
        for mode in [LoadMode::Full, LoadMode::Incremental, LoadMode::Cdc] {
            let resolve = |block: serde_json::Value| {
                resolve_partition(
                    "e",
                    &load_with("clickhouse", serde_json::json!({ "partition": block })),
                    mode,
                    &specs,
                    SpecFit::Strict,
                )
            };
            for (block, expr) in [
                (
                    serde_json::json!({ "column": "ts", "granularity": "hour" }),
                    "intDiv(toYYYYMMDDhhmmss(`ts`), 10000)",
                ),
                (
                    serde_json::json!({ "column": "naive", "granularity": "hour" }),
                    "intDiv(toYYYYMMDDhhmmss(`naive`), 10000)",
                ),
                (serde_json::json!({ "column": "ts" }), "toYYYYMMDD(`ts`)"),
                (serde_json::json!({ "column": "d" }), "toYYYYMMDD(`d`)"),
                (
                    serde_json::json!({ "column": "d", "granularity": "month" }),
                    "toYYYYMM(`d`)",
                ),
                (
                    serde_json::json!({ "column": "ts", "granularity": "year" }),
                    "toYear(`ts`)",
                ),
            ] {
                let p = resolve(block.clone()).unwrap().unwrap();
                assert_eq!(p.expr, expr, "{mode:?} {block}");
                assert_eq!(p.key.column(), block["column"].as_str());
            }
            let err = |block| resolve(block).unwrap_err().to_string();
            for (block, want) in [
                (
                    serde_json::json!({ "column": "d", "granularity": "hour" }),
                    "`d` is a DATE32, which has no hours",
                ),
                (
                    serde_json::json!({ "column": "n" }),
                    "cannot partition on `n` (INT64)",
                ),
                (
                    serde_json::json!({ "ingestion": "day" }),
                    "ClickHouse has no load-time partitions",
                ),
                (
                    serde_json::json!({ "range": { "column": "n", "start": 0, "end": 10, "interval": 1 } }),
                    "`range` is BigQuery's integer-range partitioning",
                ),
                (
                    serde_json::json!({ "column": "ts", "expiration_days": 30 }),
                    "sets no partition expiry or partition filter",
                ),
                (
                    serde_json::json!({ "column": "ts", "require_filter": true }),
                    "sets no partition expiry or partition filter",
                ),
            ] {
                let e = err(block.clone());
                assert!(e.contains(want), "{mode:?} {block}: {e}");
            }
        }
    }

    /// Only a ClickHouse CDC log partitioned by something other than a creation stamp warns.
    #[test]
    fn a_clickhouse_change_log_warns_when_its_partition_column_can_move() {
        let ch = crate::targets::targets()
            .warehouse_of(&load_with("clickhouse", serde_json::json!({})).target);
        let bq = crate::targets::targets()
            .warehouse_of(&load_with("bigquery", serde_json::json!({})).target);
        let key = |c: &str| PartitionKey::Time {
            column: Some(c.into()),
            granularity: Granularity::Month,
        };
        let w = moving_partition_warning("e", ch, LoadMode::Cdc, &key("updated_at"))
            .expect("a mutation stamp moves");
        assert!(
            w.contains("partitioned by `updated_at`, which is not a creation stamp")
                && w.contains("The view still reads only the latest"),
            "{w}"
        );
        assert!(moving_partition_warning("e", ch, LoadMode::Cdc, &key("event_date")).is_some());
        assert_eq!(
            moving_partition_warning("e", ch, LoadMode::Cdc, &key("CreatedAt")),
            None
        );
        for mode in [LoadMode::Full, LoadMode::Incremental] {
            assert_eq!(
                moving_partition_warning("e", ch, mode, &key("updated_at")),
                None
            );
        }
        assert_eq!(
            moving_partition_warning("e", bq, LoadMode::Cdc, &key("updated_at")),
            None
        );
    }

    #[test]
    fn snowflake_partition_is_a_leading_date_trunc_and_refuses_bigquery_only_forms() {
        let specs = [
            typed("ts", SfType::TimestampNtz),
            typed("d", SfType::Date),
            typed("n", SfType::NumberPs(38, 0)),
        ];
        let resolve = |block: serde_json::Value| {
            resolve_partition(
                "e",
                &load_with("snowflake", serde_json::json!({ "partition": block })),
                LoadMode::Full,
                &specs,
                SpecFit::Strict,
            )
        };
        let p = resolve(serde_json::json!({ "column": "ts", "granularity": "month" }))
            .unwrap()
            .unwrap();
        assert_eq!(p.expr, "DATE_TRUNC('MONTH', \"TS\")");
        assert_eq!(
            resolve(serde_json::json!({ "column": "d" }))
                .unwrap()
                .unwrap()
                .expr,
            "DATE_TRUNC('DAY', \"D\")"
        );
        let err = |block| resolve(block).unwrap_err().to_string();
        let e = err(serde_json::json!({ "column": "ts", "expiration_days": 30 }));
        assert!(e.contains("Snowflake has no partition expiry"), "{e}");
        let e = err(serde_json::json!({ "column": "ts", "require_filter": true }));
        assert!(e.contains("Snowflake has no partition expiry"), "{e}");
        let e = err(serde_json::json!({ "ingestion": "day" }));
        assert!(e.contains("no `range` or `ingestion` partitions"), "{e}");
        let e = err(
            serde_json::json!({ "range": { "column": "n", "start": 0, "end": 10, "interval": 1 } }),
        );
        assert!(e.contains("no `range` or `ingestion` partitions"), "{e}");
        let e = err(serde_json::json!({ "column": "n" }));
        assert!(e.contains("cannot partition on `n` (NUMBER)"), "{e}");
    }

    #[test]
    fn the_hourly_limit_warning_offers_the_lossless_fix_first_and_names_expiry_a_deletion() {
        let w = plan::hourly_limit_warning("e");
        let day = w
            .find("use `granularity: day`")
            .expect("names the day granularity");
        let exp = w.find("`expiration_days`").expect("mentions the expiry");
        assert!(day < exp, "the lossless fix comes first: {w}");
        assert!(
            w.contains("BigQuery then DELETES every partition older than that"),
            "{w}"
        );
    }

    #[test]
    fn hourly_partitions_outlive_the_table_without_a_short_expiry() {
        let bq = crate::targets::targets()
            .warehouse_of(&load_with("bigquery", serde_json::json!({})).target);
        let hourly = |column: Option<&str>| PartitionKey::Time {
            column: column.map(String::from),
            granularity: Granularity::Hour,
        };
        assert!(hourly_partitions_outlive_the_table(
            bq,
            &hourly(Some("ts")),
            None
        ));
        assert!(hourly_partitions_outlive_the_table(
            bq,
            &hourly(None),
            Some(417)
        ));
        assert!(!hourly_partitions_outlive_the_table(
            bq,
            &hourly(Some("ts")),
            Some(416)
        ));
        let daily = PartitionKey::Time {
            column: Some("ts".into()),
            granularity: Granularity::Day,
        };
        assert!(!hourly_partitions_outlive_the_table(bq, &daily, None));
        assert_eq!(HOURLY_LIFETIME_DAYS, 416);
        for other in ["snowflake", "clickhouse"] {
            let target = crate::targets::targets()
                .warehouse_of(&load_with(other, serde_json::json!({})).target);
            assert!(
                !hourly_partitions_outlive_the_table(target, &hourly(Some("ts")), None),
                "the cap is BigQuery's: {other}"
            );
        }
    }

    #[test]
    fn partition_keys_compare_by_column_and_spec() {
        let time = |c: Option<&str>, g| PartitionKey::Time {
            column: c.map(String::from),
            granularity: g,
        };
        assert!(time(Some("ts"), Granularity::Day).same_as(&time(Some("TS"), Granularity::Day)));
        assert!(!time(Some("ts"), Granularity::Day).same_as(&time(Some("ts"), Granularity::Month)));
        assert!(!time(Some("ts"), Granularity::Day).same_as(&time(None, Granularity::Day)));
        let range = |interval| PartitionKey::Range {
            column: "n".into(),
            start: 0,
            end: 100,
            interval,
        };
        assert!(range(5).same_as(&range(5)));
        assert!(!range(5).same_as(&range(10)));
        assert!(!range(5).same_as(&time(Some("n"), Granularity::Day)));
        assert_eq!(time(Some("ts"), Granularity::Day).describe(), "`ts` by day");
        assert_eq!(
            time(None, Granularity::Hour).describe(),
            "load time by hour"
        );
        assert_eq!(range(5).describe(), "`n` in steps of 5 from 0 to 100");
        assert_eq!(Granularity::Hour.coarser(), Some(Granularity::Day));
        assert_eq!(Granularity::Year.coarser(), None);
        assert_eq!(Granularity::parse_sql("MONTH"), Some(Granularity::Month));
        assert_eq!(Granularity::parse_sql("WEEK"), None);
    }

    /// A `keyset_incremental` export plans as an incremental load ordered by its key, so each run's delta is appended instead of replacing the rows earlier runs loaded.
    #[test]
    fn a_keyset_incremental_export_plans_an_append_ordered_by_its_key() {
        let plan = |extra: &str| {
            let cfg = crate::config::Config::from_yaml(&format!(
                "source:\n  type: postgres\n  url: \"postgresql://localhost/test\"\n\
                 exports:\n  - name: ev\n    table: ev\n    mode: chunked\n    \
                 chunk_by_key: id\n    cursor_column: ts\n{extra}    format: parquet\n    \
                 destination:\n      type: gcs\n      bucket: b\n      prefix: ev/\n\
                 load:\n  target: bigquery\n  project: p\n  dataset: d\n"
            ))
            .unwrap();
            let load = cfg.load.clone().unwrap();
            let reports = vec![report("ev", vec![col("id", TargetStatus::Ok)])];
            build_plans(&cfg, &load, reports).unwrap().remove(0)
        };
        let inc = plan("    keyset_incremental: true\n");
        assert_eq!(inc.mode, LoadMode::Incremental);
        assert_eq!(inc.cursor_column.as_deref(), Some("id"));
        let snapshot = plan("");
        assert_eq!(snapshot.mode, LoadMode::Full);
        assert_eq!(snapshot.cursor_column.as_deref(), Some("ts"));
    }

    /// A Mongo `source.mongo.resume` export continues past its last `_id` exactly as `keyset_incremental` does, so it plans the same append ordered by `_id`.
    #[test]
    fn a_mongo_resume_export_plans_an_append_ordered_by_its_id() {
        let plan = |resume: bool| {
            let cfg = crate::config::Config::from_yaml(&format!(
                "source:\n  type: mongo\n  url: \"mongodb://localhost/test\"\n  \
                 mongo:\n    page_size: 500\n    resume: {resume}\n\
                 exports:\n  - name: ev\n    table: ev\n    mode: full\n    format: parquet\n    \
                 destination:\n      type: gcs\n      bucket: b\n      prefix: ev/\n\
                 load:\n  target: bigquery\n  project: p\n  dataset: d\n"
            ))
            .unwrap();
            let load = cfg.load.clone().unwrap();
            let reports = vec![report("ev", vec![col("_id", TargetStatus::Ok)])];
            build_plans(&cfg, &load, reports).unwrap().remove(0)
        };
        let resumed = plan(true);
        assert_eq!(resumed.mode, LoadMode::Incremental);
        assert_eq!(resumed.cursor_column.as_deref(), Some("_id"));
        let snapshot = plan(false);
        assert_eq!(snapshot.mode, LoadMode::Full);
        assert_eq!(snapshot.cursor_column, None);
    }

    /// The code of a failed plan-time check.
    fn code_of<T: std::fmt::Debug>(r: Result<T>) -> Option<&'static str> {
        crate::error::error_code(&r.unwrap_err())
    }

    /// Every plan-time refusal names its code: keys, reserved and look-alike names, colliding targets, the staging prefix and the destination type.
    #[test]
    fn each_plan_time_refusal_carries_its_code() {
        let specs = [typed("id", BqType::Int64), typed("v", BqType::String)];
        let keys = |extra| {
            resolve_keys(
                "e",
                &load_with("bigquery", extra),
                None,
                &specs,
                SpecFit::Strict,
            )
        };
        for extra in [
            serde_json::json!({ "pk": ["idd"] }),
            serde_json::json!({ "cluster_by": ["nope"] }),
            serde_json::json!({ "cluster_by": ["id", "v", "id", "v", "id"] }),
        ] {
            assert_eq!(code_of(keys(extra)), Some("RIVET_LOAD_KEY_COLUMN_INVALID"));
        }
        let partitioned = load_with(
            "bigquery",
            serde_json::json!({ "partition": { "column": "nope", "granularity": "day" } }),
        );
        let partition =
            resolve_partition("e", &partitioned, LoadMode::Full, &specs, SpecFit::Strict);
        assert_eq!(code_of(partition), Some("RIVET_LOAD_KEY_COLUMN_INVALID"));
        let odd = load_with(
            "bigquery",
            serde_json::json!({ "partition": { "column": "a b", "granularity": "day" } }),
        );
        let partition = resolve_partition("e", &odd, LoadMode::Full, &specs, SpecFit::Strict);
        assert_eq!(code_of(partition), Some("RIVET_LOAD_IDENTIFIER_UNSAFE"));

        let mut one = vec![spec_named("\u{441}omment")];
        assert_eq!(
            code_of(fold_lookalike_columns(
                "e",
                warehouse_of("snowflake"),
                &mut one,
                no_action
            )),
            Some("RIVET_LOAD_LOOKALIKE_COLUMN")
        );
        assert_eq!(
            code_of(reject_duplicate_target_tables(
                warehouse("bigquery"),
                &[("orders", LoadMode::Full), ("orders", LoadMode::Full)]
            )),
            Some("RIVET_LOAD_TARGET_COLLISION")
        );
        let dest = |p: &str| crate::config::DestinationConfig {
            prefix: Some(p.to_string()),
            ..Default::default()
        };
        for prefix in ["exports/{date}/{export}/", "e/{run_id}/"] {
            assert_eq!(
                code_of(resolve_load_prefix(&dest(prefix), "orders", "bkt")),
                Some("RIVET_LOAD_STAGING_PREFIX_INVALID")
            );
        }
    }

    /// A table refused at plan time keeps its code, and a whole config refused names its own.
    #[test]
    fn a_plan_refusal_and_a_config_refusal_carry_their_codes() {
        let cfg = crate::config::Config::from_yaml(
            r#"
source: { type: postgres, url: "postgresql://localhost/test" }
exports:
  - { name: clash, table: clash, mode: cdc, format: parquet, destination: { type: gcs, bucket: b, prefix: c/ } }
load: { target: bigquery, project: p, dataset: d, cluster_by: none, pk: [id] }
"#,
        )
        .unwrap();
        let reports = vec![report(
            "clash",
            vec![
                col("id", TargetStatus::Ok),
                col("comment", TargetStatus::Ok),
                col("\u{441}omment", TargetStatus::Ok),
            ],
        )];
        let plans = build_plans(&cfg, cfg.load.as_ref().unwrap(), reports).unwrap();
        assert_eq!(
            code_of(plans[0].refused()),
            Some("RIVET_LOAD_LOOKALIKE_COLUMN")
        );
        let mut reserved = plans[0].clone();
        reserved.refusal = None;
        reserved.specs.push(spec_named("__op"));
        assert_eq!(
            code_of(reserved.refused()),
            Some("RIVET_LOAD_RESERVED_COLUMN")
        );
        for op in ["load", "compact"] {
            assert_eq!(
                code_of(crate::load::pin::pin_plan_to_its_run(
                    &reserved,
                    &crate::state::StateStore::open_in_memory().unwrap(),
                    &cfg,
                    op
                )),
                Some("RIVET_LOAD_RESERVED_COLUMN"),
                "{op} refuses before any pin"
            );
        }

        let s3 = crate::config::Config::from_yaml(
            r#"
source: { type: postgres, url: "postgresql://localhost/test" }
exports:
  - { name: alpha, table: alpha, mode: full, format: parquet, destination: { type: s3, bucket: b1, prefix: a/ } }
load: { target: bigquery, project: p, dataset: d }
"#,
        )
        .unwrap();
        let reports = vec![report("alpha", vec![col("id", TargetStatus::Ok)])];
        assert_eq!(
            code_of(build_plans(&s3, s3.load.as_ref().unwrap(), reports)),
            Some("RIVET_LOAD_DESTINATION_TYPE_UNSUPPORTED")
        );
    }

    /// `--export` / `--table` take what they name and refuse a name the config does not load, listing what it does load.
    #[test]
    fn a_selection_takes_what_it_names_and_refuses_what_the_config_does_not_load() {
        let cfg = crate::config::Config::from_yaml(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: alpha
    table: public.alpha
    mode: full
    format: parquet
    destination: { type: gcs, bucket: b, prefix: alpha/ }
  - name: orders_base
    table: orders
    mode: full
    format: parquet
    destination: { type: gcs, bucket: b, prefix: base/ }
  - name: customers_base
    table: customers
    mode: full
    format: parquet
    destination: { type: gcs, bucket: b, prefix: cust/ }
  - name: stream
    tables: [orders, customers]
    mode: cdc
    format: parquet
    cdc:
      checkpoint: ./cdc.ckpt
      backfill: [orders_base, customers_base]
    destination: { type: gcs, bucket: b, prefix: cdc/ }
load:
  target: bigquery
  project: p
  dataset: d
"#,
        )
        .unwrap();
        let sel = |export: Option<&str>, table: Option<&str>| Selection {
            export: export.map(str::to_string),
            table: table.map(str::to_string),
        };
        let refusal = |s: Selection| {
            let err = s.check(&cfg).expect_err("must refuse");
            (crate::error::error_code(&err), format!("{err:#}"))
        };

        assert!(sel(None, None).keeps("alpha", "public_alpha"));
        assert!(sel(Some("alpha"), None).keeps("alpha", "x"));
        assert!(!sel(Some("alpha"), None).keeps("stream", "x"));
        assert!(sel(None, Some("orders")).keeps("stream", "orders"));
        assert!(!sel(None, Some("orders")).keeps("stream", "customers"));
        assert!(!sel(Some("alpha"), Some("orders")).keeps("stream", "orders"));
        assert!(!sel(Some("stream"), Some("orders")).keeps("stream", "customers"));
        assert!(sel(Some("stream"), Some("orders")).keeps("stream", "orders"));

        sel(None, None).check(&cfg).unwrap();
        sel(Some("stream"), None).check(&cfg).unwrap();
        sel(None, Some("public_alpha")).check(&cfg).unwrap();
        sel(Some("stream"), Some("customers")).check(&cfg).unwrap();

        assert_eq!(
            refusal(sel(Some("orders_base"), None)),
            (
                Some("RIVET_CLI_EXPORT_UNKNOWN"),
                "export 'orders_base' is not loaded by this config.\n  Loaded exports: alpha, stream"
                    .to_string()
            ),
            "a backfill recipe runs inside its CDC export and is not loaded by name"
        );
        assert_eq!(
            refusal(sel(Some("alpha"), Some("customers"))),
            (
                Some("RIVET_CLI_TABLE_UNKNOWN"),
                "table 'customers' is not loaded by export 'alpha'.\n  Loaded tables: public_alpha"
                    .to_string()
            )
        );
        assert_eq!(
            refusal(sel(None, Some("nope"))),
            (
                Some("RIVET_CLI_TABLE_UNKNOWN"),
                "table 'nope' is not loaded by this config.\n  Loaded tables: customers, orders, public_alpha"
                    .to_string()
            )
        );
        assert_eq!(list_or_none(&[]), "(none)");
        assert_eq!(list_or_none(&["a", "b"]), "a, b");
        let stream = cfg.exports.iter().find(|e| e.name == "stream").unwrap();
        assert_eq!(
            units_of(stream),
            vec![Some("orders".to_string()), Some("customers".to_string())]
        );
        assert_eq!(units_of(&cfg.exports[0]), vec![None]);
    }
}

/// Each warehouse's loader names the server its config names, as the load ledger keeps it.
#[test]
fn each_loader_names_the_server_of_its_config() {
    use crate::load::plan::{LoadMode, LoadTarget};
    let server = |target: LoadTarget| {
        let mut plan = crate::load_tests::test_plan(LoadMode::Incremental, "gs://b/p/");
        plan.load.target = target;
        crate::targets::build_loader(&plan, "run", &Default::default()).server()
    };
    let clickhouse = LoadTarget::Clickhouse {
        url: "https://CH-a:9999/?x=1".into(),
        database: "d".into(),
        user: "u".into(),
        password_env: "RIVET_CH_WIRE_TEST_PASSWORD".into(),
        named_collection: None,
        ca_file: None,
        allow_plaintext: false,
    };
    let snowflake = LoadTarget::Snowflake {
        account: "Org-Acct".into(),
        user: "U".into(),
        private_key_path: "/k.p8".into(),
        role: None,
        warehouse: "W".into(),
        database: "D".into(),
        schema: "S".into(),
        storage_integration: "I".into(),
    };
    let bigquery = LoadTarget::Bigquery {
        project: "p".into(),
        dataset: "d".into(),
    };
    assert_eq!(server(clickhouse), "ch-a:9999");
    assert_eq!(server(snowflake), "org-acct");
    assert_eq!(server(bigquery), "");
}

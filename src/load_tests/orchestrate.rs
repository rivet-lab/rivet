//! The load orchestrator graded over the fake loader and the real warehouse dialects.

#[cfg(test)]
use rivet_load::facade::load::orchestrate::*;

mod load_ledger_tests {
    use crate::load_tests::orchestrate::live_only_decisions;
    use rivet_load::facade::load::orchestrate::{
        IncrementalReport, Ledger, LegLedger, LoadCtx, LoadJob, aggregate_load_failures,
        build_missing_base, cdc_ok_line, cdc_work, execute_load, failures_of, full_leg,
        holds_whole_table_pass, load_incremental_job, load_one_cdc_base, ownership_after_leg,
        rebaseline_refusal, rebaseline_shape, rebuild_note, require_pk, resolve_run_id,
        take_table_lease, up_to_date_line,
    };

    use crate::error::Result;
    use crate::load;
    use crate::load::ledger::ownership_of;
    use crate::load::looks::Looks;
    use crate::load::result::Work;
    use crate::load::staging::{bucket_writers, cleanup_target_leased};
    use crate::state::{CommandState, LoadRecord, StateStore};

    #[test]
    fn the_shared_pool_helpers_keep_state_leases_and_failures() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        let command = CommandState::of(cfg.to_str().unwrap());
        let state = command.store().expect("a writable dir opens");

        let lease = take_table_lease(&state, &"p.d.orders".into(), "p.d.orders").unwrap();
        assert!(lease.is_held(), "the first taker holds the table");
        let Err(busy) = take_table_lease(&state, &"p.d.orders".into(), "p.d.orders") else {
            panic!("a held table must refuse a second taker");
        };
        assert!(format!("{busy:#}").contains("p.d.orders"), "{busy:#}");
        drop(lease);

        drop(state);
        let ledger = Ledger::of(&command, None, 1).unwrap();
        assert_eq!(ledger.workers, 1);
        let working = ledger.store("load");
        assert!(working.is_some());
        assert_eq!(
            command.open_stores(),
            1,
            "the one worker takes the open store"
        );
        let lost = |ledger: &Ledger<'_>| {
            let e = ledger.no_outcome("load", "orders");
            (crate::error::classify_exit(&e), format!("{e:#}"))
        };
        assert_eq!(lost(&ledger).0, 6, "a worker that had its store panicked");
        std::fs::remove_dir_all(dir.path()).unwrap();
        assert!(ledger.store("load").is_none());
        let (exit, said) = lost(&ledger);
        assert_eq!(exit, 1, "a directory that is gone is no retry: {said}");
        assert!(said.contains("Nothing was written"), "{said}");
        let gone = CommandState::of(cfg.to_str().unwrap());
        let Err(unopened) = Ledger::of(&gone, None, 1) else {
            panic!("a state that cannot be opened must stop the command");
        };
        assert!(format!("{unopened:#}").contains("nothing was written"));

        let failed = failures_of(vec![
            Ok(()),
            Err(test_anyhow!("a")),
            Ok(()),
            Err(test_anyhow!("b")),
        ]);
        assert_eq!(
            failed.iter().map(|e| e.to_string()).collect::<Vec<_>>(),
            ["a", "b"]
        );
    }

    #[test]
    fn resolve_run_id_treats_blank_as_absent() {
        assert_eq!(resolve_run_id(Some("abc".into())), "abc");
        for blank in [Some(String::new()), Some("   ".into())] {
            let id = resolve_run_id(blank.clone());
            assert!(
                !id.trim().is_empty(),
                "blank {blank:?} must yield a generated id, got {id:?}"
            );
        }
        assert!(!resolve_run_id(None).is_empty());
    }

    #[test]
    fn require_pk_error_names_the_export_not_the_table() {
        use load::plan::{CdcLayout, LoadMode, LoadPlan, LoadSection, LoadTarget};
        let plan = LoadPlan {
            targets: crate::targets::targets(),
            deleted_flag: false,
            renames: Vec::new(),
            rename_warnings: Vec::new(),
            refusal: None,
            landings: Vec::new(),
            declares_types: true,
            export_name: "c1".into(),
            unit: None,
            table: "content_items".into(),
            partition: None,
            specs: vec![],
            gcs_prefix: String::new(),
            destination: crate::config::DestinationConfig::default(),
            load: LoadSection {
                deleted_flag: None,
                layout: None,
                target: LoadTarget::Bigquery {
                    project: "p".into(),
                    dataset: "d".into(),
                },
                cleanup_source: false,
                pk: load::plan::KeyColumns::Auto,
                allow_source_drift: false,
                gc_orphans: false,
                cluster_by: load::plan::KeyColumns::Auto,
                partition: None,
            },
            mode: LoadMode::Cdc,
            cursor_column: None,
            continued_key: false,
            pk: vec![],
            clustering: load::plan::Clustering::Auto(vec![]),
            pinned_run: None,
            layout: CdcLayout::LogAndView,
            source_key: String::new(),
        };
        let err = require_pk(&plan, "cdc").unwrap_err().to_string();
        assert!(err.contains("export `c1`"), "must name the export: {err}");
        assert!(
            !err.contains("content_items"),
            "must NOT label the table as the export: {err}"
        );

        for mode in [LoadMode::Cdc, LoadMode::Incremental] {
            let err = require_pk(&plan, mode.ledger_str())
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(&format!("is mode: {}", mode.ledger_str())),
                "the refusal must name the export's OWN mode, not a fixed label: {err}"
            );
        }

        let mut keyless = plan.clone();
        keyless.continued_key = true;
        keyless.load.pk = load::plan::KeyColumns::None;
        assert_eq!(
            require_pk(&keyless, "incremental").unwrap_err().to_string(),
            format!(
                "export `c1` loads by append (each run carries only the keys past the last one) but \
                 has no primary key for the current-state dedup view — its `load:` block sets \
                 `pk: none`, so name the key there instead (e.g. `pk: [id]`). {}",
                crate::sql::UNHELD_KEY
            )
        );
    }

    /// Round-7 rebuild of the round-6 guard: the SHAPE is prefix-anchored (a `snapshot` segment in the operator's own prefix, or a multiplex table named `snapshot`, must not read as a re-baseline), and the REFUSAL message prescribes the truncate-then-rerun sequence that the warehouse-probed condition makes safe.
    #[test]
    fn rebaseline_shape_is_prefix_anchored_and_the_refusal_names_the_sequence() {
        let plan_prefix = "gs://b/exports/orders";
        assert!(rebaseline_shape(
            &["gs://b/exports/orders/snapshot/part-0.parquet".into()],
            plan_prefix
        ));
        assert!(!rebaseline_shape(
            &["gs://b/exports/orders/cdc-000000.parquet".into()],
            plan_prefix
        ));
        assert!(!rebaseline_shape(
            &["gs://b/analytics/snapshot/orders/cdc-000000.parquet".into()],
            "gs://b/analytics/snapshot/orders"
        ));
        assert!(!rebaseline_shape(
            &["gs://b/exports/base/snapshot/cdc-000000.parquet".into()],
            "gs://b/exports/base/snapshot"
        ));
        let msg = rebaseline_refusal("p.d.t", &crate::bigquery::BigQuery);
        assert!(msg.contains("TRUNCATE TABLE `p.d.t__changes`"));
        let sf = rebaseline_refusal("d.s.t", &crate::snowflake::Snowflake);
        assert!(
            sf.contains("TRUNCATE TABLE d.s.\"T__CHANGES\";") && !sf.contains("TRUNCATE TABLE `"),
            "the pasted remedy must parse on Snowflake (no back-ticks in the STATEMENT): {sf}"
        );
        assert!(msg.contains("re-run this same"));
        assert!(msg.contains("Nothing was consumed"));
    }

    const TARGET: &str = "proj.ds.orders";

    fn ctx<'a>(state: &'a StateStore, load_id: &'a str) -> LoadCtx<'a> {
        LoadCtx {
            source_ident: String::new(),
            active_at_fetch: Some(Default::default()),
            marker_active: Default::default(),
            source_prefix: "gs://b/p/",
            state,
            load_id,
            export_name: "orders",
            target: TARGET.into(),
            warehouse: "bigquery",
            mode: load::plan::LoadMode::Cdc,
        }
    }

    #[test]
    fn record_success_logs_the_load_and_marks_its_runs_loaded() {
        let s = StateStore::open_in_memory().unwrap();
        ctx(&s, "L1").record_success(&["r1".into(), "r2".into()], 5);
        let loads = s.loads().recent_loads(Some(TARGET), 10).unwrap();
        assert_eq!(loads.len(), 1);
        assert_eq!(loads[0].status, "success");
        assert_eq!(loads[0].rows_loaded, 5);
        let loaded = s.loads().loaded_source_run_ids(&TARGET.into()).unwrap();
        assert!(
            loaded.contains("r1") && loaded.contains("r2"),
            "a successful load marks its runs so the next load skips them"
        );
    }

    /// A row count the ledger cannot hold writes no row, rather than a smaller number.
    #[test]
    fn a_row_count_past_the_ledger_is_not_recorded_as_another_number() {
        let s = StateStore::open_in_memory().unwrap();
        let most = u64::try_from(i64::MAX).unwrap();
        ctx(&s, "L1").record_success(&["r1".into()], most + 1);
        assert!(s.loads().recent_loads(Some(TARGET), 10).unwrap().is_empty());
        ctx(&s, "L2").record_success(&["r1".into()], most);
        let loads = s.loads().recent_loads(Some(TARGET), 10).unwrap();
        assert_eq!(loads[0].rows_loaded, i64::MAX);
    }

    #[test]
    fn record_success_marks_its_run_even_at_zero_rows() {
        let s = StateStore::open_in_memory().unwrap();
        ctx(&s, "L1").record_success(&["r_empty".into()], 0);
        let loads = s.loads().recent_loads(Some(TARGET), 10).unwrap();
        assert_eq!(loads.len(), 1);
        assert_eq!(loads[0].status, "success");
        assert_eq!(loads[0].rows_loaded, 0);
        assert!(
            s.loads()
                .loaded_source_run_ids(&TARGET.into())
                .unwrap()
                .contains("r_empty"),
            "a 0-row successful load still marks its run — not re-processed forever"
        );
    }

    #[test]
    fn record_skip_logs_a_zero_row_success_and_marks_nothing() {
        let s = StateStore::open_in_memory().unwrap();
        ctx(&s, "L1").record_skip();
        let loads = s.loads().recent_loads(Some(TARGET), 10).unwrap();
        assert_eq!(loads.len(), 1);
        assert_eq!(loads[0].status, "success");
        assert_eq!(loads[0].rows_loaded, 0);
        assert!(
            s.loads()
                .loaded_source_run_ids(&TARGET.into())
                .unwrap()
                .is_empty(),
            "an up-to-date no-op consumes no runs"
        );
    }

    #[test]
    fn a_same_load_id_skip_or_refusal_does_not_disown_the_table() {
        for status in ["skip", "refused"] {
            let s = StateStore::open_in_memory().unwrap();
            ctx(&s, "L1").record_success(&["r1".into()], 5);
            assert!(s.loads().has_landed_load(&TARGET.into()).unwrap());
            if status == "skip" {
                ctx(&s, "L1").record_skip();
            } else {
                ctx(&s, "L1").record(&[], 0, "refused");
            }
            assert!(
                s.loads().has_landed_load(&TARGET.into()).unwrap(),
                "a same-id {status} re-run must not disown the table"
            );
        }
    }

    /// A CDC load job over an fs-backed prefix rooted at `dir`, against an empty fake warehouse.
    fn cdc_job<'a>(
        dir: &tempfile::TempDir,
        state: &'a StateStore,
        plan: &'a load::plan::LoadPlan,
    ) -> LoadJob<'a> {
        LoadJob {
            plan,
            state,
            load_id: "L1",
            allow_source_drift: false,
            mode: load::plan::LoadMode::Cdc,
            loader: Box::new(crate::load_tests::fake_loader(0)),
            store: crate::destination::gcs::GcsStore::open_fs(&dir.path().display().to_string())
                .expect("a filesystem-backed store"),
            journal: Default::default(),
            view_order: None,
        }
    }

    /// The closed ledger row every finished run leaves behind.
    fn finished_row(state: &StateStore, run: &str) {
        state
            .runs()
            .begin_run_under_lease(run, "orders", "src", "gs://b/p/", "2026-08-21T00:00:00Z")
            .unwrap();
        state
            .runs()
            .finish_run(run, "success", "2026-08-21T00:05:00Z")
            .unwrap();
    }

    /// A CDC load plan for `table` whose prefix `gs://b/p/` is the `p/` directory under `dir`.
    fn cdc_plan(dir: &tempfile::TempDir, table: &str) -> load::plan::LoadPlan {
        use load::plan::{CdcLayout, LoadMode, LoadPlan, LoadSection, LoadTarget};
        LoadPlan {
            targets: crate::targets::targets(),
            source_key: String::new(),
            deleted_flag: false,
            renames: Vec::new(),
            rename_warnings: Vec::new(),
            refusal: None,
            landings: Vec::new(),
            declares_types: true,
            export_name: "orders".into(),
            unit: None,
            table: table.into(),
            partition: None,
            specs: vec![],
            gcs_prefix: "gs://b/p/".to_string(),
            destination: crate::config::DestinationConfig {
                destination_type: crate::config::DestinationType::Local,
                path: Some(dir.path().display().to_string()),
                ..Default::default()
            },
            load: LoadSection {
                deleted_flag: None,
                layout: None,
                target: LoadTarget::Bigquery {
                    project: "p".into(),
                    dataset: "d".into(),
                },
                cleanup_source: false,
                pk: load::plan::KeyColumns::Auto,
                allow_source_drift: false,
                gc_orphans: false,
                cluster_by: load::plan::KeyColumns::Auto,
                partition: None,
            },
            mode: LoadMode::Cdc,
            cursor_column: None,
            continued_key: false,
            pk: vec![],
            clustering: load::plan::Clustering::Auto(vec![]),
            pinned_run: None,
            layout: CdcLayout::LogAndView,
        }
    }

    /// Drive an up-to-date load: the run closure must never be reached.
    fn load_nothing(job: LoadJob<'_>) {
        let out = execute_load(
            job,
            |_| {},
            |_, _, _, _: &mut LegLedger<'_>| -> Result<(u64, ())> {
                panic!("nothing is staged under the prefix — the run closure must not run")
            },
            |_, (), _| {},
        )
        .expect("an up-to-date load is not an error");
        assert!(out.is_none(), "an up-to-date load reports no work");
    }

    /// The load ENVELOPE, driven offline for the first time.
    #[test]
    fn the_load_envelope_records_one_skip_row_for_an_empty_prefix() {
        let dir = tempfile::tempdir().expect("a temp prefix");
        let state = StateStore::open_in_memory().unwrap();
        let plan = cdc_plan(&dir, "orders");
        load_nothing(cdc_job(&dir, &state, &plan));

        let loads = state.loads().recent_loads(Some("db.orders"), 10).unwrap();
        assert_eq!(loads.len(), 1, "exactly one audit row per load, always");
        assert_eq!(loads[0].status, "success");
        assert_eq!(loads[0].rows_loaded, 0);
        assert!(
            state
                .loads()
                .loaded_source_run_ids(&"db.orders".into())
                .unwrap()
                .is_empty(),
            "an up-to-date no-op consumes no runs"
        );
    }

    /// A stop raised while the runs are selected, before anything is written, is on the record as `refused` and the next cycle refuses again by the same code.
    #[test]
    fn a_mixed_split_generation_is_journaled_refused_and_refuses_again() {
        let state = StateStore::open_in_memory().unwrap();
        mixed_split_generation_refuses_twice(&state, "orders_split");
    }

    /// The same rule on a shared Postgres ledger, where the `refused` row outlives the process and the next cycle is another process.
    #[test]
    fn pg_a_mixed_split_generation_is_journaled_refused_and_refuses_again() {
        let Ok(url) = crate::host_env::EnvVar::TestStateUrl.var() else {
            return crate::skip_log::skip_live("RIVET_TEST_STATE_URL unset");
        };
        if !url.starts_with("postgres") {
            return crate::skip_log::skip_live("RIVET_TEST_STATE_URL is not a postgres URL");
        }
        let state = StateStore::open_at_ref(&crate::state::StateRef::Postgres(url.into())).unwrap();
        let table = format!("orders_split_{}", std::process::id());
        mixed_split_generation_refuses_twice(&state, &table);
    }

    /// Two load cycles over a prefix holding two split generations, on `state`.
    fn mixed_split_generation_refuses_twice(state: &StateStore, table: &str) {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = cdc_plan(&dir, table);
        plan.mode = load::plan::LoadMode::Full;
        for (run, unit, lo, hi) in [
            ("r1", "orders#0", None, Some("500")),
            ("r2", "orders#1", Some("500"), None),
            ("r3", "orders#2", None, Some("300")),
        ] {
            let part = format!("{run}.parquet");
            let mut m = live_only_decisions::success_manifest(run, &part);
            m.export_name = unit.into();
            m.mode = "batch".into();
            m.split_window = Some(crate::manifest::SplitWindow {
                key_column: "id".into(),
                lo: lo.map(str::to_string),
                hi: hi.map(str::to_string),
            });
            live_only_decisions::write_at(&dir, &format!("p/{part}"), b"x");
            live_only_decisions::write_at(
                &dir,
                &format!("p/manifest-{run}.json"),
                &serde_json::to_vec(&m).unwrap(),
            );
        }
        let fqtn = format!("db.{table}");
        for cycle in 1..=2 {
            let mut job = cdc_job(&dir, state, &plan);
            job.mode = load::plan::LoadMode::Full;
            let err = execute_load(
                job,
                |_| {},
                |_, _, _, _| -> Result<(u64, ())> {
                    panic!("a mixed generation must stop before the run closure")
                },
                |_, (), _| {},
            )
            .err()
            .unwrap_or_else(|| panic!("cycle {cycle}: the mixed generation is refused"));
            crate::error::assert_coded(&err, "RIVET_LOAD_SPLIT_GENERATIONS_MIXED", 5);
            let loads = state.loads().recent_loads(Some(&fqtn), 10).unwrap();
            assert_eq!(
                loads.iter().map(|l| l.status.as_str()).collect::<Vec<_>>(),
                vec!["refused"],
                "cycle {cycle}: the stop is on the record, once per load id"
            );
            assert!(
                err.is::<load::Refused>(),
                "cycle {cycle}: typed as a stop before the write: {err:#}"
            );
            assert!(
                !state
                    .loads()
                    .has_landed_load(&fqtn.as_str().into())
                    .unwrap(),
                "cycle {cycle}: a refusal is never rivet's own attempt"
            );
        }
    }

    /// Runs that produced no files (an idle CDC cycle) are consumed by the load that found nothing in them.
    #[test]
    fn a_load_consumes_the_runs_that_produced_no_files() {
        let dir = tempfile::tempdir().expect("a temp prefix");
        let state = StateStore::open_in_memory().unwrap();
        let plan = cdc_plan(&dir, "orders_idle");
        for run in ["r-idle-1", "r-idle-2"] {
            finished_row(&state, run);
            let mut m = live_only_decisions::success_manifest(run, "unused.parquet");
            m.parts.clear();
            m.part_count = 0;
            m.row_count = 0;
            live_only_decisions::write_at(
                &dir,
                &format!("p/manifest-{run}.json"),
                &serde_json::to_vec(&m).unwrap(),
            );
        }
        load_nothing(cdc_job(&dir, &state, &plan));

        let consumed = state
            .loads()
            .loaded_source_run_ids(&"db.orders_idle".into())
            .unwrap();
        assert!(
            consumed.contains("r-idle-1") && consumed.contains("r-idle-2"),
            "both empty runs are recorded consumed: {consumed:?}"
        );
        let loads = state
            .loads()
            .recent_loads(Some("db.orders_idle"), 10)
            .unwrap();
        assert_eq!(loads.len(), 1);
        assert_eq!(
            (loads[0].status.as_str(), loads[0].rows_loaded),
            ("success", 0)
        );
    }

    /// A full export whose newest run is empty means the source is empty.
    #[test]
    fn an_empty_full_run_reaches_the_warehouse_write() {
        let dir = tempfile::tempdir().expect("a temp prefix");
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = cdc_plan(&dir, "orders_emptied");
        plan.mode = load::plan::LoadMode::Full;
        let mut m = live_only_decisions::success_manifest("r-empty", "unused.parquet");
        m.parts.clear();
        m.part_count = 0;
        m.row_count = 0;
        live_only_decisions::write_at(
            &dir,
            "p/manifest-r-empty.json",
            &serde_json::to_vec(&m).unwrap(),
        );
        let mut job = cdc_job(&dir, &state, &plan);
        job.mode = load::plan::LoadMode::Full;
        let reached = std::cell::Cell::new(false);
        let out = execute_load(
            job,
            |_| {},
            |_, _, inputs, _| -> Result<(u64, ())> {
                assert!(inputs.uris.is_empty(), "an empty run hands no files");
                reached.set(true);
                Ok((0, ()))
            },
            |_, (), _| {},
        );
        assert!(
            reached.get(),
            "an emptied full source must reach the warehouse write: {out:?}"
        );
    }

    /// The up-to-date line names the mode, the table and the warehouse, word for word.
    #[test]
    fn the_up_to_date_line_names_the_mode_table_and_warehouse() {
        let dir = tempfile::tempdir().expect("a temp prefix");
        let state = StateStore::open_in_memory().unwrap();
        let plan = cdc_plan(&dir, "orders");
        assert_eq!(
            up_to_date_line(&cdc_job(&dir, &state, &plan)),
            "  cdc load orders → bigquery: up to date — every extraction run already loaded"
        );
    }

    /// A staged part holding a date BigQuery cannot hold is refused by code before the warehouse write, in every mode; the part one day inside the range reaches it.
    #[test]
    fn a_part_outside_bigquery_range_is_refused_before_the_warehouse_write() {
        use crate::types::target::{BqType, TargetColumnSpec, TargetStatus};
        use arrow::array::Date32Array;
        let part = |days: i32| {
            let col = crate::test_arrow::array_ref(Date32Array::from(vec![days]));
            let batch = arrow::record_batch::RecordBatch::try_from_iter([("d", col)]).unwrap();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            buf
        };
        for mode in [load::plan::LoadMode::Cdc, load::plan::LoadMode::Full] {
            for (days, refused) in [(-719_163, true), (-719_162, false)] {
                let dir = tempfile::tempdir().expect("a temp prefix");
                let state = StateStore::open_in_memory().unwrap();
                let mut plan = cdc_plan(&dir, "orders_dates");
                plan.mode = mode;
                plan.specs = vec![TargetColumnSpec {
                    column_name: "d".into(),
                    target_type: BqType::Date.into(),
                    autoload_type: BqType::Date.into(),
                    status: TargetStatus::Ok,
                    note: None,
                    cast_sql: None,
                    fill: None,
                    read_from: None,
                }];
                let m = one_part("r-d", part(days).len());
                live_only_decisions::write_at(
                    &dir,
                    "p/manifest-r-d.json",
                    &serde_json::to_vec(&m).unwrap(),
                );
                live_only_decisions::write_at(&dir, "p/part-0.parquet", &part(days));
                let reached = std::cell::Cell::new(false);
                let mut job = cdc_job(&dir, &state, &plan);
                job.mode = mode;
                let out = execute_load(
                    job,
                    |_| {},
                    |_, _, _, _| -> Result<(u64, ())> {
                        reached.set(true);
                        Ok((1, ()))
                    },
                    |_, (), _| {},
                );
                assert_eq!(reached.get(), !refused, "{mode:?} {days}: {out:?}");
                match (refused, out) {
                    (true, Err(e)) => assert_eq!(
                        crate::error::error_code(&e),
                        Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"),
                        "{e:#}"
                    ),
                    (false, Ok(_)) => {}
                    (_, other) => panic!("{mode:?} {days}: {other:?}"),
                }
            }
        }
    }

    /// A staged part holding a NULL list is refused by code before the warehouse write, in every mode; an empty list, a list holding a NULL element, a column the plan does not declare a list and a change log's delete row reach it.
    #[test]
    fn a_null_list_part_is_refused_before_the_warehouse_write() {
        use crate::types::target::{BqType, TargetColumnSpec, TargetStatus};
        use arrow::array::{Int32Builder, ListBuilder, StringArray};
        let part = |tags: &[Option<Vec<Option<i32>>>], ops: Option<&[&str]>| {
            let mut b = ListBuilder::new(Int32Builder::new());
            for t in tags {
                match t {
                    Some(items) => {
                        for i in items {
                            b.values().append_option(*i);
                        }
                        b.append(true);
                    }
                    None => b.append(false),
                }
            }
            let mut cols = vec![("tags", crate::test_arrow::array_ref(b.finish()))];
            if let Some(ops) = ops {
                cols.push(("__op", std::sync::Arc::new(StringArray::from(ops.to_vec()))));
            }
            let batch = arrow::record_batch::RecordBatch::try_from_iter(cols).unwrap();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            buf
        };
        let list_spec = TargetColumnSpec {
            column_name: "tags".into(),
            target_type: BqType::Array(Box::new(BqType::Int64)).into(),
            autoload_type: BqType::Array(Box::new(BqType::Int64)).into(),
            status: TargetStatus::Ok,
            note: None,
            cast_sql: None,
            fill: None,
            read_from: None,
        };
        let one = || Some(vec![Some(1)]);
        let cases: [(&str, bool, Vec<u8>, bool); 6] = [
            ("null", true, part(&[one(), None], None), true),
            ("empty", true, part(&[one(), Some(vec![])], None), false),
            (
                "null element",
                true,
                part(&[Some(vec![Some(1), None])], None),
                false,
            ),
            ("undeclared", false, part(&[None], None), false),
            (
                "delete row",
                true,
                part(&[one(), None], Some(&["insert", "delete"])),
                false,
            ),
            (
                "update row",
                true,
                part(&[one(), None], Some(&["insert", "update"])),
                true,
            ),
        ];
        for mode in [load::plan::LoadMode::Cdc, load::plan::LoadMode::Full] {
            for (name, declared, bytes, refused) in &cases {
                let delete_row_in_a_full_load =
                    *name == "delete row" && mode == load::plan::LoadMode::Full;
                let refused = *refused || delete_row_in_a_full_load;
                let dir = tempfile::tempdir().expect("a temp prefix");
                let state = StateStore::open_in_memory().unwrap();
                let mut plan = cdc_plan(&dir, "orders_lists");
                plan.mode = mode;
                plan.specs = if *declared {
                    vec![list_spec.clone()]
                } else {
                    vec![]
                };
                let m = one_part("r-l", bytes.len());
                live_only_decisions::write_at(
                    &dir,
                    "p/manifest-r-l.json",
                    &serde_json::to_vec(&m).unwrap(),
                );
                live_only_decisions::write_at(&dir, "p/part-0.parquet", bytes);
                let reached = std::cell::Cell::new(false);
                let mut job = cdc_job(&dir, &state, &plan);
                job.mode = mode;
                let out = execute_load(
                    job,
                    |_| {},
                    |_, _, _, _| -> Result<(u64, ())> {
                        reached.set(true);
                        Ok((1, ()))
                    },
                    |_, (), _| {},
                );
                assert_eq!(reached.get(), !refused, "{name} {mode:?}: {out:?}");
                match (refused, out) {
                    (true, Err(e)) => {
                        assert_eq!(
                            crate::error::error_code(&e),
                            Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"),
                            "{e:#}"
                        );
                        assert!(
                            format!("{e:#}").contains("column `tags` holds a NULL list"),
                            "{e:#}"
                        );
                    }
                    (false, Ok(_)) => {}
                    (_, other) => panic!("{name} {mode:?}: {other:?}"),
                }
            }
        }
    }

    /// A run that DID produce files is loaded, not consumed as empty beside the idle ones.
    #[test]
    fn a_load_with_files_reaches_the_warehouse_write() {
        let dir = tempfile::tempdir().expect("a temp prefix");
        let state = StateStore::open_in_memory().unwrap();
        let plan = cdc_plan(&dir, "orders_busy");
        let m = one_part("r-busy", b"PAR1".len());
        live_only_decisions::write_at(
            &dir,
            "p/manifest-r-busy.json",
            &serde_json::to_vec(&m).unwrap(),
        );
        live_only_decisions::write_at(&dir, "p/part-0.parquet", b"PAR1");
        let reached = std::cell::Cell::new(false);
        let out = execute_load(
            cdc_job(&dir, &state, &plan),
            |_| {},
            |_, _, _, _| -> Result<(u64, ())> {
                reached.set(true);
                Ok((1, ()))
            },
            |_, (), _| {},
        );
        assert!(
            reached.get(),
            "a run with a part must reach the warehouse write: {out:?}"
        );
    }

    /// A first full load that failed owns nothing.
    #[test]
    fn a_retry_after_a_failed_first_load_refuses_a_table_that_appeared_since() {
        let dir = tempfile::tempdir().expect("a temp prefix");
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = cdc_plan(&dir, "orders_retry");
        plan.mode = load::plan::LoadMode::Full;
        let m = one_part("r-1", b"PAR1".len());
        live_only_decisions::write_at(
            &dir,
            "p/manifest-r-1.json",
            &serde_json::to_vec(&m).unwrap(),
        );
        live_only_decisions::write_at(&dir, "p/part-0.parquet", b"PAR1");

        let mut first = cdc_job(&dir, &state, &plan);
        first.mode = load::plan::LoadMode::Full;
        let failed = execute_load(
            first,
            |_| {},
            |_, _, _, _| -> Result<(u64, ())> {
                test_bail!("the insert into the swap table failed")
            },
            |_, (), _| {},
        );
        assert!(failed.is_err(), "the first load fails: {failed:?}");
        assert_eq!(
            state
                .loads()
                .recent_loads(Some("db.orders_retry"), 10)
                .unwrap()[0]
                .status,
            "failed"
        );

        let mut retry = cdc_job(&dir, &state, &plan);
        retry.mode = load::plan::LoadMode::Full;
        retry.load_id = "L2";
        retry.loader = Box::new(
            crate::load_tests::fake_loader(0).with_kind("orders_retry", load::ObjectKind::Table),
        );
        let err = execute_load(
            retry,
            |_| {},
            |_, _, _, _| -> Result<(u64, ())> {
                panic!("a table rivet never loaded must be refused before the write")
            },
            |_, (), _| {},
        )
        .expect_err("the foreign table is refused");
        crate::error::assert_coded(&err, "RIVET_LOAD_TARGET_NOT_RIVETS", 5);
        assert!(
            format!("{err:#}").contains("consumed no run"),
            "the refusal says a never-completed first load can be dropped safely: {err:#}"
        );
    }

    /// The manifest of `run` whose one part, `part-0.parquet`, holds `bytes` bytes.
    fn one_part(run: &str, bytes: usize) -> crate::manifest::RunManifest {
        let mut m = live_only_decisions::success_manifest(run, "part-0.parquet");
        m.parts[0].size_bytes = u64::try_from(bytes).unwrap();
        m
    }

    /// Stage one successful run with one part under the plan's `p/` prefix.
    fn stage_run(dir: &tempfile::TempDir, run: &str, mode: &str) {
        let part = format!("part-{run}.parquet");
        let mut m = live_only_decisions::success_manifest(run, &part);
        m.mode = mode.into();
        live_only_decisions::write_at(
            dir,
            &format!("p/manifest-{run}.json"),
            &serde_json::to_vec(&m).unwrap(),
        );
        live_only_decisions::write_at(dir, &format!("p/{part}"), b"x");
    }

    /// Stage CDC run `run` as a `Success` manifest holding exactly `parts`, the way each roll rewrites it.
    fn stage_cdc_parts(dir: &tempfile::TempDir, run: &str, started_at: &str, parts: &[&str]) {
        let mut m = live_only_decisions::success_manifest(run, parts[0]);
        m.mode = "cdc".into();
        m.started_at = started_at.into();
        m.finished_at = started_at.into();
        m.parts = parts
            .iter()
            .enumerate()
            .map(|(i, path)| crate::manifest::ManifestPart {
                part_id: u32::try_from(i).unwrap(),
                path: (*path).into(),
                rows: 1,
                size_bytes: 1,
                content_fingerprint: format!("xxh3:{i:016x}"),
                content_md5: String::new(),
                status: crate::manifest::PartStatus::Committed,
            })
            .collect();
        m.part_count = u32::try_from(parts.len()).unwrap();
        m.row_count = i64::try_from(parts.len()).unwrap();
        for part in parts {
            live_only_decisions::write_at(dir, &format!("p/{part}"), b"x");
        }
        live_only_decisions::write_at(
            dir,
            &format!("p/manifest-{run}.json"),
            &serde_json::to_vec(&m).unwrap(),
        );
    }

    /// One load cycle over the staged prefix: the part files it handed the warehouse.
    fn delivered_by_cycle(
        dir: &tempfile::TempDir,
        state: &StateStore,
        plan: &load::plan::LoadPlan,
        load_id: &str,
    ) -> std::collections::BTreeSet<String> {
        let delivered = std::cell::RefCell::new(std::collections::BTreeSet::new());
        let mut job = cdc_job(dir, state, plan);
        job.load_id = load_id;
        execute_load(
            job,
            |_| {},
            |_, _, inputs, _| -> Result<(u64, ())> {
                delivered.borrow_mut().extend(
                    inputs
                        .uris
                        .iter()
                        .map(|u| u.rsplit('/').next().unwrap().to_string()),
                );
                Ok((u64::try_from(inputs.uris.len()).unwrap(), ()))
            },
            |_, (), _| {},
        )
        .expect("the load cycle succeeds");
        delivered.into_inner()
    }

    /// Where the ledger row of the CDC run `r-cdc` lives, if anywhere.
    enum RowAt {
        LoadState,
        Nowhere,
        OtherState,
    }

    /// A CDC run that rolls twice while a load overlaps it; the parts every cycle delivered, unioned.
    fn parts_delivered_across_a_growing_run(table: &str, row: RowAt) -> Vec<String> {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let other = StateStore::open_in_memory().unwrap();
        let plan = cdc_plan(&dir, table);
        let begin = |s: &StateStore| {
            s.runs()
                .begin_run_under_lease(
                    "r-cdc",
                    "orders",
                    "src",
                    "gs://b/p/",
                    "2026-08-21T00:00:00Z",
                )
                .unwrap()
        };
        match row {
            RowAt::LoadState => begin(&state),
            RowAt::OtherState => begin(&other),
            RowAt::Nowhere => {}
        }
        let mut seen = std::collections::BTreeSet::new();
        stage_cdc_parts(&dir, "r-cdc", "2026-08-21T00:00:00Z", &["part-0.parquet"]);
        seen.extend(delivered_by_cycle(&dir, &state, &plan, "L1"));
        stage_cdc_parts(
            &dir,
            "r-cdc",
            "2026-08-21T00:00:00Z",
            &["part-0.parquet", "part-1.parquet"],
        );
        seen.extend(delivered_by_cycle(&dir, &state, &plan, "L2"));
        if matches!(row, RowAt::LoadState) {
            state
                .runs()
                .finish_run("r-cdc", "success", "2026-08-21T00:05:00Z")
                .unwrap();
        }
        seen.extend(delivered_by_cycle(&dir, &state, &plan, "L3"));
        seen.into_iter().collect()
    }

    const BOTH_PARTS: [&str; 2] = ["part-0.parquet", "part-1.parquet"];

    /// A load that overlaps a CDC run whose ledger row is in the load's state delivers every part the run wrote.
    #[test]
    fn a_load_overlapping_a_cdc_run_with_a_row_delivers_every_part() {
        assert_eq!(
            parts_delivered_across_a_growing_run("grow_row", RowAt::LoadState),
            BOTH_PARTS
        );
    }

    /// A load that overlaps a CDC run no ledger lists delivers every part the run wrote.
    #[test]
    fn a_load_overlapping_a_cdc_run_with_no_row_delivers_every_part() {
        assert_eq!(
            parts_delivered_across_a_growing_run("grow_no_row", RowAt::Nowhere),
            BOTH_PARTS
        );
    }

    /// A load from a second state database delivers every part of a CDC run whose row is in the first.
    #[test]
    fn a_load_overlapping_a_cdc_run_over_a_foreign_state_delivers_every_part() {
        assert_eq!(
            parts_delivered_across_a_growing_run("grow_foreign", RowAt::OtherState),
            BOTH_PARTS
        );
    }

    /// With no row and a newer CDC run under the prefix, the older run is consumed and the newer stays retryable.
    #[test]
    fn a_cdc_run_with_no_row_is_consumed_once_a_newer_run_exists_and_not_before() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = cdc_plan(&dir, "grow_newer");
        stage_cdc_parts(&dir, "r-old", "2026-08-21T00:00:00Z", &["old-0.parquet"]);
        stage_cdc_parts(&dir, "r-new", "2026-08-21T01:00:00Z", &["new-0.parquet"]);
        let first = delivered_by_cycle(&dir, &state, &plan, "L1");
        assert_eq!(
            first.iter().cloned().collect::<Vec<_>>(),
            ["new-0.parquet", "old-0.parquet"]
        );
        let loaded = state
            .loads()
            .loaded_source_run_ids(&"db.grow_newer".into())
            .unwrap();
        assert!(
            loaded.contains("r-old"),
            "the superseded run is consumed: {loaded:?}"
        );
        assert!(
            !loaded.contains("r-new"),
            "the newest run may still be writing and stays retryable: {loaded:?}"
        );
        let again = delivered_by_cycle(&dir, &state, &plan, "L2");
        assert_eq!(again.iter().cloned().collect::<Vec<_>>(), ["new-0.parquet"]);
    }

    /// A manifest of `mode` for `run` in `family`, started at `started_at`, keyed as the bucket lists it.
    fn listed(
        run: &str,
        mode: &str,
        family: &str,
        started_at: &str,
        status: crate::manifest::ManifestStatus,
    ) -> (String, crate::manifest::RunManifest) {
        let mut m = live_only_decisions::success_manifest(run, "part.parquet");
        m.mode = mode.into();
        m.export_family = family.into();
        m.started_at = started_at.into();
        m.status = status;
        (format!("p/manifest-{run}.json"), m)
    }

    fn ids(set: &std::collections::HashSet<String>) -> Vec<&str> {
        let mut ids: Vec<&str> = set.iter().map(String::as_str).collect();
        ids.sort_unstable();
        ids
    }

    /// A CDC run no ledger row accounts for is writing unless a newer CDC run of its family exists.
    #[test]
    fn a_cdc_run_without_a_row_is_writing_until_a_newer_run_of_its_family_exists() {
        use crate::manifest::ManifestStatus::Success;
        let state = StateStore::open_in_memory().unwrap();
        let at = |run, family, started| listed(run, "cdc", family, started, Success);
        let two = [
            at("r-old", "orders", "2026-08-21T00:00:00Z"),
            at("r-new", "orders", "2026-08-21T01:00:00Z"),
        ];
        assert_eq!(ids(&bucket_writers(&state, &two)), ["r-new"]);
        let tie = [
            at("r-a", "orders", "2026-08-21T00:00:00Z"),
            at("r-b", "orders", "2026-08-21T00:00:00Z"),
        ];
        assert_eq!(ids(&bucket_writers(&state, &tie)), ["r-a", "r-b"]);
        let families = [
            at("r-a", "orders", "2026-08-21T00:00:00Z"),
            at("r-b", "items", "2026-08-21T01:00:00Z"),
        ];
        assert_eq!(ids(&bucket_writers(&state, &families)), ["r-a", "r-b"]);
        finished_row(&state, "r-new");
        assert!(bucket_writers(&state, &two).is_empty());
        state
            .runs()
            .begin_run_under_lease(
                "r-old",
                "orders",
                "src",
                "gs://b/p/",
                "2026-08-21T00:00:00Z",
            )
            .unwrap();
        assert!(
            bucket_writers(&state, &two).is_empty(),
            "a running row is the ledger's to report, not the bucket's"
        );
    }

    /// Everything but a CDC run without a row reads as before.
    #[test]
    fn the_bucket_writers_of_every_other_run_are_the_running_markers() {
        use crate::manifest::ManifestStatus::{Running, Success};
        let state = StateStore::open_in_memory().unwrap();
        let batch = [
            listed(
                "r-batch",
                "batch",
                "orders",
                "2026-08-21T00:00:00Z",
                Success,
            ),
            listed("r-mark", "batch", "orders", "2026-08-21T01:00:00Z", Running),
        ];
        assert_eq!(ids(&bucket_writers(&state, &batch)), ["r-mark"]);
        let cdc = [listed(
            "r-cdc",
            "cdc",
            "orders",
            "2026-08-21T00:00:00Z",
            Success,
        )];
        assert_eq!(
            ids(&bucket_writers(&state, &cdc)),
            ["r-cdc"],
            "no ledger row says it ended"
        );
        let marker = [listed(
            "r-cdc",
            "cdc",
            "orders",
            "2026-08-21T00:00:00Z",
            Running,
        )];
        assert_eq!(ids(&bucket_writers(&state, &marker)), ["r-cdc"]);
    }

    /// The statuses the ledger holds for `target`, newest first.
    fn statuses(state: &StateStore, target: &str) -> Vec<String> {
        state
            .loads()
            .recent_loads(Some(target), 10)
            .unwrap()
            .into_iter()
            .map(|l| l.status)
            .collect()
    }

    /// What one load cycle left: its error, the warehouse writes, the ledger rows, the next ownership.
    #[derive(Debug, PartialEq)]
    struct Cycle {
        refusal: Option<String>,
        typed: bool,
        exit: Option<(i32, Option<&'static str>)>,
        writes: Vec<String>,
        ledger: Vec<String>,
        next: load::Ownership,
    }

    impl Cycle {
        /// Read what a finished load left in the fake warehouse and in the ledger.
        fn observed(
            err: Option<anyhow::Error>,
            writes: &std::cell::RefCell<Vec<String>>,
            state: &StateStore,
            target: &str,
        ) -> Self {
            Cycle {
                refusal: err.as_ref().map(|e| format!("{e:#}")),
                typed: err.as_ref().is_some_and(|e| e.is::<load::Refused>()),
                exit: err
                    .as_ref()
                    .map(|e| (crate::error::classify_exit(e), crate::error::error_code(e))),
                writes: writes.borrow().clone(),
                ledger: statuses(state, target),
                next: ownership_of(state, &target.into(), "load"),
            }
        }

        /// A stop that wrote nothing, is journaled `refused` only, and says `needle`.
        fn stopped_saying(&self, needle: &str) -> bool {
            self.typed
                && self.writes.is_empty()
                && self.ledger.iter().all(|s| s == "refused")
                && self.refusal.as_deref().is_some_and(|m| m.contains(needle))
        }
    }

    /// One base-and-buffer CDC cycle through the production closure, over `fake`.
    fn cdc_base_cycle(
        dir: &tempfile::TempDir,
        state: &StateStore,
        plan: &load::plan::LoadPlan,
        load_id: &str,
        fake: crate::load_tests::FakeLoader,
    ) -> Cycle {
        let writes = fake.writes();
        let mut job = cdc_job(dir, state, plan);
        job.load_id = load_id;
        job.loader = Box::new(fake);
        let err = load_one_cdc_base(job, &["id".to_string()], false).err();
        Cycle::observed(err, &writes, state, &format!("db.{}", plan.table))
    }

    /// A first base-and-buffer load reports the baseline it landed.
    #[test]
    fn a_first_cdc_load_reports_the_baseline_it_landed_in_the_base() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = base_plan(&dir, "first_base");
        stage_run(&dir, "r-base", "full");
        let mut job = cdc_job(&dir, &state, &plan);
        job.loader = Box::new(crate::load_tests::fake_loader(1));
        let report = load_one_cdc_base(job, &["id".to_string()], false)
            .unwrap()
            .expect("the baseline loads");
        let work: Work = cdc_work(&report);
        assert_eq!(
            (work.rows, work.wrote.as_deref(), work.buffer.as_deref()),
            (1, Some("db.first_base"), None)
        );
        assert!(cdc_ok_line(&report).starts_with("baseline: 1 row(s) landed in `db.first_base`"));
    }

    /// A load whose baseline landed in the base and whose stream buffered changes reports both legs' rows.
    #[test]
    fn a_cdc_load_of_a_baseline_and_changes_reports_both_legs() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = base_plan(&dir, "both_legs");
        stage_run(&dir, "r-base", "full");
        stage_run(&dir, "r-cdc", "cdc");
        let mut job = cdc_job(&dir, &state, &plan);
        job.loader = Box::new(crate::load_tests::fake_loader(1));
        let report = load_one_cdc_base(job, &["id".to_string()], false)
            .unwrap()
            .expect("both legs load");
        let work: Work = cdc_work(&report);
        assert_eq!(
            (work.rows, work.wrote.as_deref(), work.buffer.as_deref()),
            (2, Some("db.both_legs"), Some("db.both_legs__changes"))
        );
    }

    /// A first base-and-buffer load whose baseline lands alone still cleans the staged baseline under `cleanup_source`.
    #[test]
    fn a_baseline_loaded_alone_is_cleaned_under_cleanup_source() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = base_plan(&dir, "alone_cleaned");
        plan.load.cleanup_source = true;
        plan.gcs_prefix = "gs://alone-cleaned/p/".into();
        finished_row(&state, "r-base");
        stage_run(&dir, "r-base", "full");
        let mut job = cdc_job(&dir, &state, &plan);
        job.loader = Box::new(crate::load_tests::fake_loader(1));
        let report = load_one_cdc_base(job, &["id".to_string()], false)
            .unwrap()
            .expect("the baseline loads");
        assert!(report.baseline.is_some() && report.source_cleaned);
        assert!(!dir.path().join("p/part-r-base.parquet").exists());
        assert!(
            cdc_ok_line(&report).ends_with(" (source cleaned)"),
            "{}",
            cdc_ok_line(&report)
        );
    }

    /// A baseline whose stream also buffers is cleaned once, after both legs.
    #[test]
    fn a_baseline_and_its_buffer_leg_are_cleaned_once_after_both() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = base_plan(&dir, "buffer_cleans");
        plan.load.cleanup_source = true;
        plan.gcs_prefix = "gs://buffer-cleans/p/".into();
        finished_row(&state, "r-base");
        finished_row(&state, "r-cdc");
        stage_run(&dir, "r-base", "full");
        stage_run(&dir, "r-cdc", "cdc");
        let mut job = cdc_job(&dir, &state, &plan);
        job.loader = Box::new(crate::load_tests::fake_loader(1));
        let report = load_one_cdc_base(job, &["id".to_string()], false)
            .unwrap()
            .expect("both legs load");
        assert!(report.baseline.is_some() && report.source_cleaned);
        assert_eq!(left_in(&dir.path().join("p")), Vec::<String>::new());
    }

    /// Stage a successful baseline leg that exported no rows and wrote no part.
    fn stage_empty_baseline(dir: &tempfile::TempDir, run: &str) {
        let mut m = live_only_decisions::success_manifest(run, "unused.parquet");
        m.mode = "full".into();
        m.parts.clear();
        m.part_count = 0;
        m.row_count = 0;
        live_only_decisions::write_at(
            dir,
            &format!("p/manifest-{run}.json"),
            &serde_json::to_vec(&m).unwrap(),
        );
    }

    /// A base-and-buffer CDC plan over `table` with nothing staged.
    fn base_plan(dir: &tempfile::TempDir, table: &str) -> load::plan::LoadPlan {
        let mut plan = cdc_plan(dir, table);
        plan.specs = crate::load_tests::spec_ok();
        plan.pk = vec!["id".into()];
        plan.layout = load::plan::CdcLayout::BaseAndBuffer;
        plan
    }

    /// What rivet 0.31 left for a table empty at its baseline.
    fn loaded_leg(state: &StateStore, target: &str, run: &str, mode: &str, rows: i64) {
        let mut earlier = ctx(state, "L0");
        earlier.target = target.into();
        earlier.record_empty_runs(&[run.to_string()]);
        state
            .metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: "orders".into(),
                run_id: run.into(),
                total_rows: rows,
                status: "success".into(),
                mode: Some(mode.into()),
                ..Default::default()
            })
            .unwrap();
    }

    /// A table empty at the baseline gets an EMPTY base, in the load that reads the baseline, and the next cycle does not write it again.
    #[test]
    fn an_empty_baseline_builds_the_base_once() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = base_plan(&dir, "empty_base");
        stage_empty_baseline(&dir, "r-base");
        let first = cdc_base_cycle(&dir, &state, &plan, "L1", crate::load_tests::fake_loader(0));
        let again = cdc_base_cycle(
            &dir,
            &state,
            &plan,
            "L2",
            crate::load_tests::fake_loader(0).with_kind("empty_base", load::ObjectKind::Table),
        );
        assert_eq!(
            (first.refusal, first.writes, again.refusal, again.writes),
            (
                None,
                vec!["materialize empty_base".to_string()],
                None,
                vec![]
            ),
            "(cycle-1 error, cycle-1 writes, cycle-2 error, cycle-2 writes)"
        );
        assert!(
            state
                .loads()
                .loaded_source_run_ids(&"db.empty_base".into())
                .unwrap()
                .contains("r-base")
        );
    }

    /// The state rivet 0.31 and older left: the empty baseline is journaled as loaded and its manifest cleaned, no base exists, and the buffer holds the changes made since.
    #[test]
    fn a_base_an_empty_baseline_never_built_is_built_by_the_next_load() {
        use load::ObjectKind::Table;
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let (table, log, target) = ("healed", "healed__changes", "db.healed");
        let plan = base_plan(&dir, table);
        loaded_leg(&state, target, "r-base", "keyset", 0);
        loaded_leg(&state, target, "r-stream", "cdc", 7);
        let buffered = || {
            crate::load_tests::fake_loader(0)
                .with_kind(log, Table)
                .with_rows(log, 5)
        };
        let healed = cdc_base_cycle(&dir, &state, &plan, "L1", buffered());
        let again = cdc_base_cycle(
            &dir,
            &state,
            &plan,
            "L2",
            buffered().with_kind(table, Table),
        );
        assert_eq!(
            (healed.refusal, healed.writes, again.refusal, again.writes),
            (None, vec!["materialize healed".to_string()], None, vec![]),
            "(cycle-1 error, cycle-1 writes, cycle-2 error, cycle-2 writes)"
        );
    }

    /// A base-and-buffer base that already holds rows is never replaced by a whole-table pass.
    #[test]
    fn a_whole_table_pass_over_an_existing_base_is_buffered_and_never_replaces_it() {
        use load::ObjectKind::Table;
        use load::plan::{CdcLayout, LoadMode};
        let mut seen = Vec::new();
        for (tag, exists, flag) in [
            ("kept", true, true),
            ("fresh", false, true),
            ("noflag", true, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let table = format!("{tag}_inc_base");
            let plan = plan_of(
                &dir,
                &table,
                LoadMode::Incremental,
                CdcLayout::BaseAndBuffer,
            );
            loaded_before(&state, &format!("db.{table}"));
            stage_incremental_run(&dir, "r-1", "2026-10-20T00:00:00Z", None);
            let fake = || {
                let f = crate::load_tests::fake_loader(1);
                if exists {
                    f.with_kind(&table, Table).with_rows(&table, 5)
                } else {
                    f
                }
            };
            let first = incremental_cycle(&dir, &state, &plan, "L1", fake());
            let again = incremental_cycle(&dir, &state, &plan, "L2", fake());
            seen.push((
                "incremental",
                tag,
                first.refusal,
                first.writes,
                again.writes,
            ));

            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let table = format!("{tag}_cdc_base");
            let mut plan = base_plan(&dir, &table);
            plan.deleted_flag = flag;
            loaded_before(&state, &format!("db.{table}"));
            stage_run(&dir, "r-base", "keyset");
            let fake = || {
                let f = crate::load_tests::fake_loader(1);
                if exists {
                    f.with_kind(&table, Table).with_rows(&table, 5)
                } else {
                    f
                }
            };
            let first = cdc_base_cycle(&dir, &state, &plan, "L1", fake());
            let again = cdc_base_cycle(&dir, &state, &plan, "L2", fake());
            seen.push(("cdc", tag, first.refusal, first.writes, again.writes));
        }
        let w = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            seen,
            vec![
                (
                    "incremental",
                    "kept",
                    None,
                    w(&["append kept_inc_base"]),
                    w(&[])
                ),
                (
                    "cdc",
                    "kept",
                    None,
                    w(&["append kept_cdc_base", "flag absent kept_cdc_base"]),
                    w(&[])
                ),
                (
                    "incremental",
                    "fresh",
                    None,
                    w(&["materialize fresh_inc_base"]),
                    w(&[])
                ),
                (
                    "cdc",
                    "fresh",
                    None,
                    w(&["materialize fresh_cdc_base"]),
                    w(&[])
                ),
                (
                    "incremental",
                    "noflag",
                    None,
                    w(&["append noflag_inc_base"]),
                    w(&[])
                ),
                (
                    "cdc",
                    "noflag",
                    None,
                    w(&["append noflag_cdc_base"]),
                    w(&[])
                ),
            ],
            "(mode, base, cycle-1 error, cycle-1 writes, cycle-2 writes)"
        );
    }

    /// A missing base is NOT built empty when it may once have held rows, or when this state cannot say.
    #[test]
    fn a_missing_base_that_may_have_held_rows_is_never_built_empty() {
        let merged = |state: &StateStore, target: &str| {
            state
                .loads()
                .store_load(&LoadRecord {
                    load_id: "C0".into(),
                    export_name: "orders".into(),
                    target: target.into(),
                    warehouse: "bigquery".into(),
                    mode: "compact".into(),
                    source_run_ids: Vec::new(),
                    source_ident: String::new(),
                    rows_loaded: 3,
                    status: "success".into(),
                    finished_at: "2026-08-22T00:00:00Z".into(),
                })
                .unwrap();
        };
        let cases = [
            "merged before",
            "two baselines",
            "baseline had rows",
            "no run record",
            "view layout",
        ];
        let mut wrote = Vec::new();
        for case in cases {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let table = format!("kept_{}", case.replace(' ', "_"));
            let target = format!("db.{table}");
            let mut plan = base_plan(&dir, &table);
            match case {
                "baseline had rows" => loaded_leg(&state, &target, "r-base", "keyset", 3),
                "no run record" => loaded_leg(&state, &target, "r-base", "cdc", 0),
                _ => loaded_leg(&state, &target, "r-base", "keyset", 0),
            }
            match case {
                "merged before" => merged(&state, &target),
                "two baselines" => loaded_leg(&state, &target, "r-base-2", "keyset", 0),
                "view layout" => plan.layout = load::plan::CdcLayout::LogAndView,
                _ => {}
            }
            let job = cdc_job(&dir, &state, &plan);
            let writes = crate::load_tests::fake_loader(0);
            build_missing_base(&plan, job.state, &writes).unwrap();
            wrote.push((case, writes.writes().borrow().clone()));
        }
        assert_eq!(wrote, cases.map(|c| (c, Vec::<String>::new())));
    }

    /// Only a baseline leg of a base-and-buffer stream, or a full load, is a whole-table pass.
    #[test]
    fn a_whole_table_pass_is_a_full_load_or_a_base_and_buffer_baseline_leg() {
        use load::plan::{CdcLayout, LoadMode};
        let dir = tempfile::tempdir().unwrap();
        let run = |mode: &str| {
            let mut m = live_only_decisions::success_manifest("r", "p.parquet");
            m.mode = mode.into();
            vec![("k".to_string(), m)]
        };
        let plan = |mode, layout| {
            let mut p = cdc_plan(&dir, "t");
            p.mode = mode;
            p.layout = layout;
            p
        };
        let cells = [
            (LoadMode::Full, CdcLayout::LogAndView, "full", true),
            (LoadMode::Cdc, CdcLayout::BaseAndBuffer, "full", true),
            (LoadMode::Cdc, CdcLayout::BaseAndBuffer, "cdc", false),
            (LoadMode::Cdc, CdcLayout::LogAndView, "full", false),
            (
                LoadMode::Incremental,
                CdcLayout::BaseAndBuffer,
                "incremental",
                false,
            ),
        ];
        for (mode, layout, leg, want) in cells {
            assert_eq!(
                holds_whole_table_pass(&plan(mode, layout), &run(leg)),
                want,
                "{mode:?} {layout:?} leg={leg}"
            );
        }
    }

    /// The note of a rebuilt base names the table, the cause and what merges the buffer.
    #[test]
    fn the_rebuild_note_names_the_table_the_cause_and_the_next_step() {
        assert_eq!(
            rebuild_note("p.d.t"),
            "  note: `p.d.t` does not exist although its baseline was loaded: the baseline \
             held no rows, and rivet 0.31 and older created no table for one. Creating it \
             empty now; the changes buffered since are merged into it by `rivet compact`"
        );
    }

    /// One incremental cycle through the production closure, over `fake`.
    fn incremental_cycle(
        dir: &tempfile::TempDir,
        state: &StateStore,
        plan: &load::plan::LoadPlan,
        load_id: &str,
        fake: crate::load_tests::FakeLoader,
    ) -> Cycle {
        let writes = fake.writes();
        let mut job = cdc_job(dir, state, plan);
        job.load_id = load_id;
        job.mode = load::plan::LoadMode::Incremental;
        job.loader = Box::new(fake);
        let report: Result<Option<IncrementalReport>> =
            load_incremental_job(job, &["id".to_string()], "id", false, false);
        let err = report.err();
        Cycle::observed(err, &writes, state, &format!("db.{}", plan.table))
    }

    /// Into a target that takes merges a whole-table run makes the table where there is none and is merged into one that is there.
    #[test]
    fn a_whole_table_run_is_merged_into_a_table_that_is_there() {
        use load::plan::{CdcLayout, LoadMode};
        let mut seen = Vec::new();
        for kind in [load::ObjectKind::Absent, load::ObjectKind::Table] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = plan_of(&dir, "m", LoadMode::Incremental, CdcLayout::LogAndView);
            stage_incremental_run(&dir, "r-1", "2026-10-20T00:00:00Z", None);
            let fake = crate::load_tests::fake_loader(1)
                .with_kind("m", kind)
                .that_merges();
            let writes = fake.writes();
            let mut job = cdc_job(&dir, &state, &plan);
            (job.mode, job.loader) = (LoadMode::Incremental, Box::new(fake));
            let order = load::cdc::CompactOrder::Cdc(crate::config::SourceType::Postgres);
            let report = load::merge::load_by_merge(job, &["id".to_string()], &order, false);
            let rows = report.unwrap().map(|r| r.rows_appended);
            seen.push((rows, writes.borrow().clone()));
        }
        let wrote = |what: &str| (Some(1), vec![format!("merge m {what}")]);
        assert_eq!(
            seen,
            [
                wrote("whole Some(1) changes 0"),
                wrote("whole None changes 1")
            ]
        );
    }

    /// A base an empty baseline left out is built unless the buffer that held delivered rows is gone too.
    #[test]
    fn a_left_out_base_is_built_unless_its_delivered_buffer_is_gone() {
        let mut built = Vec::new();
        for (buffered_rows, buffer) in [
            (0, load::ObjectKind::Absent),
            (3, load::ObjectKind::Table),
            (3, load::ObjectKind::Absent),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = base_plan(&dir, "left_out");
            loaded_leg(&state, "db.left_out", "r-base", "keyset", 0);
            delivered_before(&state, &plan, "db.left_out", "r-0", "cdc", buffered_rows);
            let fake = crate::load_tests::fake_loader(0).with_kind("left_out__changes", buffer);
            build_missing_base(&plan, &state, &fake).unwrap();
            built.push(!fake.writes().borrow().is_empty());
        }
        assert_eq!(built, [true, true, false]);
    }

    /// A load looks at its change log once before it writes: the kind and the columns are one question, and no later check asks again.
    #[test]
    fn a_load_looks_at_its_log_once() {
        use load::ObjectKind::{Absent, Table, View};
        let asked = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let seen = asked.clone();
        let held = load::renamed::HeldColumn {
            name: "id".into(),
            lays_out: false,
        };
        let fake = crate::load_tests::fake_loader(0)
            .with_kind("t", View)
            .with_kind("t__changes", Table)
            .with_columns("t__changes", vec![held])
            .probing(move |name| seen.borrow_mut().push(name.to_string()));
        let looks = Looks::through(&fake);
        for (name, kind, columns) in [
            ("t__changes", Table, 1),
            ("t", View, 0),
            ("gone", Absent, 0),
            ("t", View, 0),
            ("gone", Absent, 0),
        ] {
            let look = looks.at(name).unwrap();
            assert_eq!((look.kind, look.columns.len()), (kind, columns), "{name}");
        }
        assert_eq!(*asked.borrow(), ["t", "gone"]);

        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let mode = load::plan::LoadMode::Incremental;
        let layout = load::plan::CdcLayout::LogAndView;
        let plan = plan_of(&dir, "t", mode, layout);
        delivered_before(&state, &plan, "db.t", "r-0", "incremental", 6);
        asked.borrow_mut().clear();
        let runs = [("k".to_string(), {
            let mut m = live_only_decisions::success_manifest("r-1", "p.parquet");
            m.mode = "incremental".into();
            let read = serde_json::json!({"strategy": "incremental", "cursor_low": "6"});
            m.source.extraction = Some(serde_json::from_value(read).unwrap());
            m
        })];
        load::missing_tables::refuse_missing_table(&plan, &state, &Looks::through(&fake), &runs)
            .unwrap();
        assert_eq!(*asked.borrow(), ["t"]);

        let base = load::plan::CdcLayout::BaseAndBuffer;
        let plan = plan_of(&dir, "t__changes", mode, base);
        delivered_before(&state, &plan, "db.t__changes", "r-0", "incremental", 6);
        asked.borrow_mut().clear();
        load::missing_tables::refuse_missing_table(&plan, &state, &Looks::through(&fake), &runs)
            .unwrap();
        assert_eq!(*asked.borrow(), ["t__changes__changes"]);
    }

    /// The note comes only when there is something to load and every table the load serves is there and empty.
    #[test]
    fn only_an_emptied_table_gets_the_note() {
        use load::ObjectKind::{Absent, Table, View};
        use load::plan::{CdcLayout, LoadMode};
        let mut delta = live_only_decisions::success_manifest("r-1", "p.parquet");
        delta.mode = "cdc".into();
        let delta = [("k".to_string(), delta)];
        let noted = |layout, table, rows, changes, changed, runs: &[_]| {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = plan_of(&dir, "emptied", LoadMode::Cdc, layout);
            delivered_before(&state, &plan, "db.emptied", "r-0", "keyset", 6);
            let fake = crate::load_tests::fake_loader(0)
                .with_kind("emptied", table)
                .with_kind("emptied__changes", changes)
                .holding("emptied", rows)
                .holding("emptied__changes", changed);
            load::missing_tables::refuse_missing_table(&plan, &state, &Looks::through(&fake), runs)
                .unwrap()
        };
        let (log, base) = (CdcLayout::LogAndView, CdcLayout::BaseAndBuffer);
        let note = noted(log, View, 9, Table, 0, &delta).expect("an emptied log");
        assert!(note.starts_with("`db.emptied` holds no rows"), "{note}");
        assert!(noted(base, Table, 0, Absent, 0, &delta).is_some(), "base");
        assert!(noted(base, Table, 0, Table, 0, &delta).is_some(), "both");
        for (layout, table, rows, changes, changed, runs, why) in [
            (log, View, 0, Table, 2, &delta[..], "the log holds rows"),
            (base, Table, 2, Table, 0, &delta[..], "the base holds rows"),
            (
                base,
                Table,
                0,
                Table,
                2,
                &delta[..],
                "the buffer holds rows",
            ),
            (log, View, 0, View, 0, &delta[..], "no table to count"),
            (log, View, 9, Table, 0, &[][..], "nothing to load"),
        ] {
            assert_eq!(
                noted(layout, table, rows, changes, changed, runs),
                None,
                "{why}"
            );
        }
    }

    /// A first load is told that a start is not recorded only for a run that paged by key and delivered rows.
    #[test]
    fn only_a_keyset_run_with_rows_is_noted_as_not_recording_its_start() {
        let noted = |strategy: &str, rows: i64| {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let layout = load::plan::CdcLayout::LogAndView;
            let plan = plan_of(&dir, "fresh", load::plan::LoadMode::Incremental, layout);
            let mut m = live_only_decisions::success_manifest("r-1", "p.parquet");
            (m.mode, m.row_count) = ("incremental".into(), rows);
            let read = serde_json::json!({"strategy": strategy, "cursor_low": "6"});
            m.source.extraction = Some(serde_json::from_value(read).unwrap());
            let (fake, runs) = (crate::load_tests::fake_loader(0), [("k".to_string(), m)]);
            load::missing_tables::refuse_missing_table(&plan, &state, &Looks::through(&fake), &runs)
                .unwrap()
        };
        let note = noted("keyset", 2).expect("a keyset run with rows");
        assert!(
            note.starts_with("`db.fresh` is created from runs of an older rivet"),
            "{note}"
        );
        for (strategy, rows) in [("keyset", 0), ("full", 2), ("full", 0)] {
            assert_eq!(noted(strategy, rows), None, "{strategy} {rows}");
        }
    }

    /// Record `run` of `plan`'s prefix as loaded into `target` with `rows`, and its staged files as gone.
    fn delivered_before(
        state: &StateStore,
        plan: &load::plan::LoadPlan,
        target: &str,
        run: &str,
        mode: &str,
        rows: i64,
    ) {
        finished_row(state, run);
        state
            .metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: "orders".into(),
                run_id: run.into(),
                total_rows: rows,
                status: "success".into(),
                mode: Some(mode.into()),
                ..Default::default()
            })
            .unwrap();
        let load_id = format!("L-{run}");
        let mut earlier = ctx(state, &load_id);
        earlier.target = target.into();
        earlier.export_name = &plan.table;
        earlier.record_success(&[run.to_string()], u64::try_from(rows).unwrap());
    }

    /// A table an earlier load wrote and the warehouse no longer has stops every load that brings only what changed since, in both layouts and modes, with something new to load or nothing, and also when the earlier load wrote another database.
    #[test]
    fn a_missing_table_stops_a_load_of_changes_on_every_cycle() {
        use load::plan::{CdcLayout, LoadMode};
        let mut wrong = Vec::new();
        for layout in [CdcLayout::LogAndView, CdcLayout::BaseAndBuffer] {
            for mode in [LoadMode::Incremental, LoadMode::Cdc] {
                for (staged, home) in [(true, "db"), (false, "db"), (true, "was"), (false, "was")] {
                    let dir = tempfile::tempdir().unwrap();
                    let state = StateStore::open_in_memory().unwrap();
                    let plan = plan_of(&dir, "gone", mode, layout);
                    delivered_before(&state, &plan, &format!("{home}.gone"), "r-0", "keyset", 6);
                    if staged {
                        match mode {
                            LoadMode::Cdc => stage_run(&dir, "r-1", "cdc"),
                            LoadMode::Incremental | LoadMode::Full => stage_incremental_run(
                                &dir,
                                "r-1",
                                "2026-08-22T00:00:00Z",
                                Some("6"),
                            ),
                        }
                    }
                    let one = |id: &str| {
                        let fake = crate::load_tests::fake_loader(1);
                        match (mode, layout) {
                            (LoadMode::Cdc, CdcLayout::BaseAndBuffer) => {
                                cdc_base_cycle(&dir, &state, &plan, id, fake)
                            }
                            (LoadMode::Cdc, CdcLayout::LogAndView) | (LoadMode::Full, _) => {
                                cycle(&dir, &state, &plan, id, fake)
                            }
                            (LoadMode::Incremental, _) => {
                                incremental_cycle(&dir, &state, &plan, id, fake)
                            }
                        }
                    };
                    for id in ["L1", "L2"] {
                        let seen = one(id);
                        let coded = seen.exit == Some((5, Some("RIVET_LOAD_TARGET_MISSING")));
                        if !(coded && seen.typed && seen.writes.is_empty()) {
                            wrong.push(format!("{layout:?} {mode:?} {staged} {home} {seen:?}"));
                        }
                    }
                }
            }
        }
        assert_eq!(wrong, Vec::<String>::new());
    }

    /// A JSON column the warehouse holds in the other form stops every load that would add rows beside it, in the log, the base or the leftover of a merge, with both ways on and nothing written; a whole-table load replaces the column.
    #[test]
    fn a_json_column_of_the_other_form_stops_a_load_that_adds_rows() {
        use crate::types::target::BqType;
        use load::plan::{CdcLayout, LoadMode};
        let array = BqType::Array(Box::new(BqType::String));
        let keep = "declare `doc: json` under `columns:` of export `orders` and load again";
        let back = "take `doc: json` out of `columns:` of export `orders` and load again";
        let drop = "drop `db.held__changes` and `db.held` where they exist";
        let (native, text) = (BqType::Json, BqType::String);
        let arrays = BqType::Array(Box::new(BqType::Json));
        let mut wrong = Vec::new();
        for (ty, held, told) in [
            (BqType::String, native.clone(), Some(keep)),
            (array.clone(), arrays, Some(drop)),
            (BqType::Json, text.clone(), Some(back)),
            (BqType::String, text.clone(), None),
            (BqType::Json, native.clone(), None),
            (array.clone(), array, None),
            (BqType::Int64, native, None),
        ] {
            for (mode, layout) in [
                (LoadMode::Incremental, CdcLayout::LogAndView),
                (LoadMode::Cdc, CdcLayout::LogAndView),
                (LoadMode::Cdc, CdcLayout::BaseAndBuffer),
                (LoadMode::Full, CdcLayout::LogAndView),
            ] {
                for at in ["held", "held__changes", "held__changes__merging", "other"] {
                    let dir = tempfile::tempdir().unwrap();
                    let state = StateStore::open_in_memory().unwrap();
                    let mut plan = plan_of(&dir, "held", mode, layout);
                    plan.specs[0].column_name = "doc".into();
                    plan.specs[0].target_type = ty.clone().into();
                    stage_incremental_run(&dir, "r-1", "2026-08-22T00:00:00Z", None);
                    let mut fake = crate::load_tests::fake_loader(1).that_folds_column_names();
                    fake.held.types = vec![load::HeldType {
                        table: at.into(),
                        column: "DOC".into(),
                        held: held.clone().into(),
                    }];
                    let seen = cycle(&dir, &state, &plan, "L1", fake);
                    let stops = mode != LoadMode::Full && at != "other";
                    let want = told.filter(|_| stops);
                    let coded = seen.exit == Some((5, Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT")));
                    let said = seen.refusal.clone().unwrap_or_default();
                    let fits = match want {
                        Some(way) => {
                            let all =
                                [way, drop, "column `doc` of `db.held", "Nothing was written"];
                            coded
                                && all.iter().all(|part| said.contains(part))
                                && seen.stopped_saying("deliver the whole table again")
                        }
                        None => !said.contains("one column cannot hold both"),
                    };
                    if !fits {
                        wrong.push(format!("{ty} {held:?} {mode:?} {layout:?} {at}: {seen:?}"));
                    }
                }
            }
        }
        assert_eq!(wrong, Vec::<String>::new());
    }

    /// Record `key` as the source key run `run` of `plan` read under.
    fn keyed(state: &StateStore, plan: &load::plan::LoadPlan, run: &str, key: Option<&[&str]>) {
        let key = key.map(|k| k.iter().map(ToString::to_string).collect::<Vec<_>>());
        let columns = ["id", "code", "tag"].map(|name| recorded(name, "text"));
        state
            .load_specs()
            .record_load_spec(&plan.export_name, None, "", &columns, key.as_deref(), run)
            .unwrap();
    }

    /// A text column `name` of the source type `native` as a run records it.
    fn recorded(name: &str, native: &str) -> crate::state::LoadSpecColumn {
        crate::state::LoadSpecColumn {
            finer_than_microsecond: false,
            in_read_key: false,
            name: name.into(),
            source_type: native.into(),
            rivet_type: crate::types::RivetType::String,
            fidelity: crate::types::TypeFidelity::Exact,
            nullable: false,
            warnings: Vec::new(),
        }
    }

    /// Record that run `run` of `plan` told its rows apart by `key`, of the columns `id`, `code` and `tag`.
    fn read_by(state: &StateStore, plan: &load::plan::LoadPlan, run: &str, key: &[&str]) {
        let key: Vec<String> = key.iter().map(ToString::to_string).collect();
        let columns = ["id", "code", "tag"].map(|name| {
            let column = crate::types::SourceColumn::simple(name, "bigint", false);
            let mapping =
                crate::types::TypeMapping::from_source(&column, crate::types::RivetType::Int64);
            crate::state::LoadSpecColumn::from_mapping(&mapping).marked_read_by(&key)
        });
        state
            .load_specs()
            .record_load_spec(&plan.export_name, None, "", &columns, None, run)
            .unwrap();
    }

    /// Stage run `run` of `mode`, ended in minute `at`, which renamed `renamed` when given.
    fn stage_ended(
        dir: &tempfile::TempDir,
        run: &str,
        mode: &str,
        at: u32,
        renamed: Option<(&str, &str)>,
    ) {
        let part = format!("part-{run}.parquet");
        let mut m = live_only_decisions::success_manifest(run, &part);
        m.mode = mode.into();
        m.finished_at = format!("2026-08-22T00:{at:02}:00Z");
        m.renamed_columns = renamed.map(|(from, to)| {
            vec![
                serde_json::from_value(
                    serde_json::json!({"from": from, "to": to, "parts_before": 0}),
                )
                .unwrap(),
            ]
        });
        live_only_decisions::write_at(
            dir,
            &format!("p/manifest-{run}.json"),
            &serde_json::to_vec(&m).unwrap(),
        );
        live_only_decisions::write_at(dir, &format!("p/{part}"), b"x");
    }

    /// The staged run `run` wrote no row.
    fn stage_no_row(dir: &tempfile::TempDir, run: &str) {
        let at = format!("p/manifest-{run}.json");
        let held = std::fs::read(dir.path().join(&at)).unwrap();
        let mut m: crate::manifest::RunManifest = serde_json::from_slice(&held).unwrap();
        (m.row_count, m.part_count) = (0, 0);
        m.parts.clear();
        live_only_decisions::write_at(dir, &at, &serde_json::to_vec(&m).unwrap());
    }

    /// Give the staged run `run` a part of `columns`, each of these text values.
    fn stage_values(dir: &tempfile::TempDir, run: &str, columns: &[(&str, [Option<&str>; 2])]) {
        let text = |values: &[Option<&str>; 2]| -> arrow::array::ArrayRef {
            std::sync::Arc::new(arrow::array::StringArray::from(values.to_vec()))
        };
        let columns = columns.iter().map(|(name, values)| (*name, text(values)));
        let batch = arrow::array::RecordBatch::try_from_iter(columns).unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let part = writer.into_inner().unwrap();
        let at = format!("p/manifest-{run}.json");
        let held = std::fs::read(dir.path().join(&at)).unwrap();
        let mut m: crate::manifest::RunManifest = serde_json::from_slice(&held).unwrap();
        m.parts[0].size_bytes = u64::try_from(part.len()).unwrap();
        live_only_decisions::write_at(dir, &at, &serde_json::to_vec(&m).unwrap());
        live_only_decisions::write_at(dir, &format!("p/part-{run}.parquet"), &part);
    }

    /// The two cycles of a stream over a table loaded under `loaded` that holds `rows` in its table and its log, with `runs` staged oldest first.
    fn cycles_after_a_key_change(
        plan: impl FnOnce(&tempfile::TempDir) -> load::plan::LoadPlan,
        loaded: Option<&[&str]>,
        rows: [u64; 2],
        runs: &[(&str, Option<&[&str]>)],
    ) -> Vec<Cycle> {
        use load::ObjectKind::{Table, View};
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = plan(&dir);
        delivered_before(&state, &plan, "db.rekeyed", "r-0", "full", 6);
        keyed(&state, &plan, "r-0", loaded);
        for (i, (mode, key)) in runs.iter().enumerate() {
            let run = format!("r-{}", 9 - i);
            stage_ended(&dir, &run, mode, u32::try_from(i).unwrap(), None);
            keyed(&state, &plan, &run, *key);
        }
        let served = match plan.layout.compacts() {
            true => Table,
            false => View,
        };
        let one = |id: &str| {
            let fake = crate::load_tests::fake_loader(1)
                .with_kind("rekeyed", served)
                .with_kind("rekeyed__changes", Table)
                .holding("rekeyed", rows[0])
                .holding("rekeyed__changes", rows[1]);
            match plan.layout.compacts() {
                true => cdc_base_cycle(&dir, &state, &plan, id, fake),
                false => cycle(&dir, &state, &plan, id, fake),
            }
        };
        vec![one("L1"), one("L2")]
    }

    /// Record that run `run` of `plan` wrote a column `v` of `source_type` as `v_type`, or nothing when `v` is `None`.
    fn typed(
        state: &StateStore,
        plan: &load::plan::LoadPlan,
        run: &str,
        v: Option<(&str, &str, crate::types::RivetType)>,
    ) {
        let Some((name, source_type, rivet_type)) = v else {
            return;
        };
        let column = crate::state::LoadSpecColumn {
            finer_than_microsecond: false,
            name: name.into(),
            source_type: source_type.into(),
            fidelity: if rivet_type == crate::types::RivetType::String {
                crate::types::TypeFidelity::LogicalString
            } else {
                crate::types::TypeFidelity::Exact
            },
            rivet_type,
            nullable: true,
            warnings: Vec::new(),
            in_read_key: false,
        };
        state
            .load_specs()
            .record_load_spec(&plan.export_name, None, "", &[column], None, run)
            .unwrap();
    }

    /// One column as a run recorded it: its name, source type and type, or `None` for a run that recorded none.
    type Typed = Option<(&'static str, &'static str, crate::types::RivetType)>;

    /// A plan of `mode` and `layout` over `table`, pinned to the run `pinned`.
    fn retyped_plan(
        dir: &tempfile::TempDir,
        table: &str,
        (mode, layout): (load::plan::LoadMode, load::plan::CdcLayout),
        pinned: &str,
    ) -> load::plan::LoadPlan {
        let mut plan = plan_of(dir, table, mode, layout);
        plan.pinned_run = Some((pinned.into(), "listing".into()));
        plan
    }

    /// The two cycles of a load of `runs`, staged oldest first and pinned to the newest, over `table` last loaded as `loaded` that holds `rows` in its table and its log.
    fn cycles_after_a_type_change(
        table: &str,
        (mode, layout): (load::plan::LoadMode, load::plan::CdcLayout),
        loaded: Typed,
        rows: [u64; 2],
        runs: &[Typed],
    ) -> Vec<Cycle> {
        cycles_after_runs_some_empty(table, (mode, layout), (loaded, rows), runs, &[])
    }

    /// [`cycles_after_a_type_change`] where the runs `empty` names by their place wrote no row.
    fn cycles_after_runs_some_empty(
        table: &str,
        (mode, layout): (load::plan::LoadMode, load::plan::CdcLayout),
        (loaded, rows): (Typed, [u64; 2]),
        runs: &[Typed],
        empty: &[usize],
    ) -> Vec<Cycle> {
        use load::ObjectKind::{Table, View};
        use load::plan::LoadMode;
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = retyped_plan(&dir, table, (mode, layout), &format!("r-{}", runs.len()));
        delivered_before(&state, &plan, &format!("db.{table}"), "r-0", "full", 6);
        typed(&state, &plan, "r-0", loaded);
        for (i, v) in runs.iter().enumerate() {
            let run = format!("r-{}", i + 1);
            let at = u32::try_from(i).unwrap();
            stage_ended(&dir, &run, mode.ledger_str(), at, None);
            if empty.contains(&i) {
                stage_no_row(&dir, &run);
            }
            typed(&state, &plan, &run, v.clone());
        }
        let base = mode == LoadMode::Cdc && plan.layout.compacts();
        let served = match base || mode == LoadMode::Full {
            true => Table,
            false => View,
        };
        let one = |id: &str| {
            let fake = crate::load_tests::fake_loader(1)
                .with_kind(table, served)
                .with_kind(&format!("{table}__changes"), Table)
                .holding(table, rows[0])
                .holding(&format!("{table}__changes"), rows[1]);
            match base {
                true => cdc_base_cycle(&dir, &state, &plan, id, fake),
                false => cycle(&dir, &state, &plan, id, fake),
            }
        };
        vec![one("L1"), one("L2")]
    }

    /// The column `v` read from `source_type` as `of`.
    fn v(source_type: &'static str, of: crate::types::RivetType) -> Typed {
        Some(("v", source_type, of))
    }

    /// Waiting runs that wrote one column under types that do not read equal, and a loaded run whose intervals, bytes or UUIDs are text now, stop the load on every cycle with both types named and nothing written.
    #[test]
    fn a_changed_column_type_stops_a_load_on_every_cycle() {
        const TABLE: &str = "type_stop";
        use crate::types::RivetType::{Binary, Date, Int32, Int64, Interval, Text, Uuid};
        use load::plan::CdcLayout::{BaseAndBuffer, LogAndView};
        use load::plan::LoadMode::{Cdc, Incremental};
        let (int, big) = (v("int4", Int32), v("int8", Int64));
        let (day, text) = (v("date", Date), v("text", Text));
        let span = v("interval", Interval);
        let mut wrong = Vec::new();
        for (mode, layout) in [
            (Incremental, LogAndView),
            (Cdc, LogAndView),
            (Cdc, BaseAndBuffer),
        ] {
            for (why, loaded, rows, runs, said) in [
                (
                    "between two waiting runs",
                    None,
                    [0, 0],
                    &[day.clone(), text.clone()][..],
                    "run r-1 wrote column `v` as date (date), now it is text (text)",
                ),
                (
                    "a run between two of the newest type",
                    None,
                    [0, 0],
                    &[big.clone(), day.clone(), big.clone()][..],
                    "run r-2 wrote column `v` as date (date), now it is int64 (int8)",
                ),
                (
                    "a narrower number",
                    None,
                    [0, 0],
                    &[big.clone(), int.clone()][..],
                    "run r-1 wrote column `v` as int64 (int8), now it is int32 (int4)",
                ),
            ] {
                for seen in cycles_after_a_type_change(TABLE, (mode, layout), loaded, rows, runs) {
                    wrong.extend(not_stopped(&seen, said).map(|w| format!("{mode:?} {why}: {w}")));
                }
            }
        }
        for (was, held) in [
            (
                span,
                "the table holds column `v` loaded as interval (interval), now it is text (text)",
            ),
            (
                v("bytea", Binary),
                "the table holds column `v` loaded as binary (bytea), now it is text (text)",
            ),
            (
                v("uuid", Uuid),
                "the table holds column `v` loaded as uuid (uuid), now it is text (text)",
            ),
        ] {
            for (layout, rows) in [(LogAndView, [3, 3]), (BaseAndBuffer, [3, 0])] {
                let (way, runs) = ((Cdc, layout), [text.clone()]);
                for seen in cycles_after_a_type_change(TABLE, way, was.clone(), rows, &runs) {
                    wrong.extend(
                        not_stopped(&seen, held).map(|w| format!("{layout:?} loaded: {w}")),
                    );
                }
            }
        }
        assert_eq!(wrong, Vec::<String>::new());
    }

    /// Why `seen` is not the coded stop that says `said` and writes nothing.
    fn not_stopped(seen: &Cycle, said: &str) -> Option<String> {
        let coded = seen.exit == Some((5, Some("RIVET_LOAD_COLUMN_TYPE_CHANGED")));
        let told = seen.refusal.as_ref().is_some_and(|r| r.contains(said));
        let kept = seen.typed && seen.writes.is_empty() && seen.ledger[0] == "refused";
        (!(coded && told && kept)).then(|| format!("{seen:?}"))
    }

    /// Types that read equal, a run that recorded no columns or wrote no row, a column another run lacks, a table that holds no older row, a loaded number in a column of another width, and a full export are no stop.
    #[test]
    fn a_load_of_types_that_read_equal_is_not_stopped() {
        const TABLE: &str = "type_equal";
        use crate::types::RivetType::{Date, Int32, Int64, Interval, Json, Text};
        use load::plan::CdcLayout::{BaseAndBuffer, LogAndView};
        use load::plan::LoadMode::{Cdc, Full, Incremental};
        let (int, big) = (v("int4", Int32), v("int8", Int64));
        let (day, text) = (v("date", Date), v("text", Text));
        let other = Some(("w", "date", Date));
        let span = v("interval", Interval);
        let document = v("document", Json);
        let stopped = |cycles: Vec<Cycle>| {
            let code = |c: &Cycle| c.exit.and_then(|(_, code)| code);
            assert!(
                cycles
                    .iter()
                    .all(|c| code(c) != Some("RIVET_LOAD_TABLE_BUSY"))
            );
            cycles
                .iter()
                .any(|c| code(c) == Some("RIVET_LOAD_COLUMN_TYPE_CHANGED"))
        };
        for (mode, layout) in [
            (Incremental, LogAndView),
            (Cdc, LogAndView),
            (Cdc, BaseAndBuffer),
        ] {
            for (why, loaded, rows, runs) in [
                (
                    "a wider number",
                    None,
                    [0, 0],
                    &[int.clone(), big.clone()][..],
                ),
                ("no record", None, [0, 0], &[None, text.clone()][..]),
                ("no newest record", None, [0, 0], &[day.clone(), None][..]),
                (
                    "another column",
                    None,
                    [0, 0],
                    &[other.clone(), text.clone()][..],
                ),
                ("emptied tables", span.clone(), [0, 0], &[text.clone()][..]),
                ("nothing new", span.clone(), [3, 3], &[][..]),
                (
                    "a loaded number that is text now",
                    int.clone(),
                    [3, 3],
                    &[text.clone()][..],
                ),
                ("a narrower number", big.clone(), [3, 3], &[int.clone()][..]),
                (
                    "a document that is text in the next run",
                    None,
                    [0, 0],
                    &[document.clone(), text.clone()][..],
                ),
                (
                    "a loaded document that is text now",
                    document.clone(),
                    [3, 3],
                    &[text.clone()][..],
                ),
            ] {
                let seen = cycles_after_a_type_change(TABLE, (mode, layout), loaded, rows, runs);
                assert!(!stopped(seen), "{mode:?} {layout:?} {why}");
            }
        }
        let left_log = (span.clone(), [3, 3], &[text.clone()][..]);
        let runs = [day, text];
        let after_a_baseline = [None, runs[0].clone(), runs[1].clone()];
        for (runs, empty, want) in [
            (&runs[..], &[0][..], false),
            (&runs[..], &[1][..], true),
            (&after_a_baseline[..], &[1][..], true),
            (&after_a_baseline[..], &[][..], true),
            (&after_a_baseline[..], &[0, 1][..], false),
        ] {
            let mode = (Cdc, LogAndView);
            let seen = cycles_after_runs_some_empty(TABLE, mode, (None, [0, 0]), runs, empty);
            let of = runs.len();
            assert_eq!(stopped(seen), want, "runs {empty:?} of {of} wrote no row");
        }
        for (loaded, rows, runs) in [(None, [3, 0], &runs[..]), left_log] {
            let seen = cycles_after_a_type_change(TABLE, (Full, LogAndView), loaded, rows, runs);
            assert!(!stopped(seen), "a full export loads its newest run alone");
        }
    }

    /// What came before the load under test.
    enum Before {
        /// A load that filled these columns.
        Filled(&'static [&'static str]),
        /// A load of a run that recorded no columns.
        Unrecorded,
        /// A load that carried no row, of a run that recorded these columns.
        Empty(&'static [&'static str]),
        Compacted,
    }

    /// The columns `names`, all text.
    fn texts(names: &[&str]) -> Vec<crate::state::LoadSpecColumn> {
        let text = |name: &&str| crate::state::LoadSpecColumn {
            in_read_key: false,
            finer_than_microsecond: false,
            name: (*name).into(),
            source_type: "text".into(),
            fidelity: crate::types::TypeFidelity::Exact,
            rivet_type: crate::types::RivetType::Text,
            nullable: true,
            warnings: Vec::new(),
        };
        names.iter().map(text).collect()
    }

    /// Two cycles of a load of `(id, v)` after `before`, over a log and a base that hold these columns, each `rows` rows.
    fn cycles_over_held_columns(
        (mode, layout): (load::plan::LoadMode, load::plan::CdcLayout),
        before: &[Before],
        (log, base): (&[&str], &[&str]),
        rows: u64,
        merges: bool,
    ) -> Vec<Cycle> {
        const TABLE: &str = "lost";
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = retyped_plan(&dir, TABLE, (mode, layout), "r-new");
        let mut v = plan.specs[0].clone();
        v.column_name = "v".into();
        plan.specs.push(v);
        let specs = state.load_specs();
        let record = |run: &str, names: &[&str]| {
            specs
                .record_load_spec(&plan.export_name, None, "", &texts(names), None, run)
                .unwrap();
        };
        let target = format!("db.{TABLE}");
        for (i, step) in before.iter().enumerate() {
            let run = format!("r-{i}");
            let deliver =
                |rows| delivered_before(&state, &plan, &target, &run, mode.ledger_str(), rows);
            match step {
                Before::Filled(names) => {
                    record(&run, names);
                    deliver(6);
                }
                Before::Unrecorded => deliver(6),
                Before::Empty(names) => {
                    record(&run, names);
                    deliver(0);
                }
                Before::Compacted => state
                    .loads()
                    .store_load(&crate::state::LoadRecord {
                        load_id: run,
                        export_name: TABLE.into(),
                        target: target.as_str().into(),
                        warehouse: "bigquery".into(),
                        mode: "compact".into(),
                        source_run_ids: Vec::new(),
                        source_ident: String::new(),
                        rows_loaded: 6,
                        status: "success".into(),
                        finished_at: chrono::Utc::now().to_rfc3339(),
                    })
                    .unwrap(),
            }
        }
        stage_ended(&dir, "r-new", mode.ledger_str(), 0, None);
        record("r-new", &["id", "v"]);
        let held = |names: &[&str]| {
            let column = |name: &&str| load::renamed::HeldColumn {
                name: (*name).into(),
                lays_out: false,
            };
            names.iter().map(column).collect::<Vec<_>>()
        };
        let changes = format!("{TABLE}__changes");
        let based = merges || layout.compacts();
        let served = match based {
            true => load::ObjectKind::Table,
            false => load::ObjectKind::View,
        };
        let one = |id: &str| {
            let mut fake = crate::load_tests::fake_loader(1)
                .with_kind(TABLE, served)
                .with_columns(&changes, held(log))
                .with_columns(TABLE, held(base))
                .holding(&changes, rows)
                .holding(TABLE, rows);
            if !log.is_empty() {
                fake = fake.with_kind(&changes, load::ObjectKind::Table);
            }
            if merges {
                fake = fake.that_merges();
            }
            match layout.compacts() && mode == load::plan::LoadMode::Cdc {
                true => cdc_base_cycle(&dir, &state, &plan, id, fake),
                false => cycle(&dir, &state, &plan, id, fake),
            }
        };
        vec![one("L1"), one("L2")]
    }

    /// A name, the mode and layout, the loads before, the columns of the log and the base, their rows, whether the target merges, and the start of the refusal.
    type LostCase<'a> = (
        &'a str,
        (load::plan::LoadMode, load::plan::CdcLayout),
        &'a [Before],
        (&'a [&'a str], &'a [&'a str]),
        u64,
        bool,
        Option<&'a str>,
    );

    /// A table that lost a column an earlier load filled stops the load on every cycle with the column named and nothing written; one that never had it, holds no row, or is not known to have had it does not.
    #[test]
    fn a_table_that_lost_a_loaded_column_stops_the_load_on_every_cycle() {
        use Before::{Compacted, Empty, Filled, Unrecorded};
        use load::plan::CdcLayout::{BaseAndBuffer, LogAndView};
        use load::plan::LoadMode::{Cdc, Full, Incremental};
        const BOTH: &[&str] = &["id", "v"];
        const ID: &[&str] = &["id"];
        const LOG: Option<&str> = Some("`db.lost__changes` has no column `v` any more");
        const BASE: Option<&str> = Some("`db.lost` has no column `v` any more");
        let log = |mode| (mode, LogAndView);
        let buffer = (Cdc, BaseAndBuffer);
        let cases: &[LostCase<'_>] = &[
            (
                "dropped",
                log(Incremental),
                &[Filled(BOTH)],
                (ID, &[]),
                3,
                false,
                LOG,
            ),
            (
                "dropped",
                log(Cdc),
                &[Filled(BOTH)],
                (ID, &[]),
                3,
                false,
                LOG,
            ),
            (
                "filled by the later load",
                log(Cdc),
                &[Filled(ID), Filled(BOTH)],
                (ID, &[]),
                3,
                false,
                LOG,
            ),
            (
                "held",
                log(Cdc),
                &[Filled(BOTH)],
                (BOTH, &[]),
                3,
                false,
                None,
            ),
            (
                "new in the source",
                log(Cdc),
                &[Filled(ID)],
                (ID, &[]),
                3,
                false,
                None,
            ),
            (
                "gone from the source, then back",
                log(Cdc),
                &[Filled(BOTH), Filled(ID)],
                (ID, &[]),
                3,
                false,
                None,
            ),
            (
                "no row in the log",
                log(Cdc),
                &[Filled(BOTH)],
                (ID, &[]),
                0,
                false,
                None,
            ),
            (
                "no log",
                log(Cdc),
                &[Filled(BOTH)],
                (&[], &[]),
                3,
                false,
                None,
            ),
            (
                "loaded by a run without a row",
                log(Cdc),
                &[Filled(ID), Empty(BOTH)],
                (ID, &[]),
                3,
                false,
                None,
            ),
            (
                "no columns recorded",
                log(Cdc),
                &[Filled(BOTH), Unrecorded],
                (ID, &[]),
                3,
                false,
                None,
            ),
            (
                "a full export",
                log(Full),
                &[Filled(BOTH)],
                (ID, &[]),
                3,
                false,
                None,
            ),
            ("buffer", buffer, &[Filled(BOTH)], (ID, BOTH), 3, false, LOG),
            ("base", buffer, &[Filled(BOTH)], (BOTH, ID), 3, false, BASE),
            (
                "base, no buffer",
                buffer,
                &[Filled(BOTH), Compacted],
                (&[], ID),
                3,
                false,
                BASE,
            ),
            (
                "new since the base",
                buffer,
                &[Filled(ID), Filled(BOTH)],
                (BOTH, ID),
                3,
                false,
                None,
            ),
            (
                "new and merged",
                buffer,
                &[Filled(ID), Filled(BOTH), Compacted],
                (&[], ID),
                3,
                false,
                BASE,
            ),
            (
                "new since the merge",
                buffer,
                &[Filled(ID), Compacted, Filled(BOTH)],
                (BOTH, ID),
                3,
                false,
                None,
            ),
            (
                "base of an unknown load",
                buffer,
                &[Unrecorded, Filled(BOTH)],
                (BOTH, ID),
                3,
                false,
                None,
            ),
            (
                "a table that merges",
                log(Incremental),
                &[Filled(BOTH)],
                (&[], ID),
                3,
                true,
                BASE,
            ),
        ];
        let mut wrong = Vec::new();
        for (why, way, before, held, rows, merges, want) in cases {
            for seen in cycles_over_held_columns(*way, before, *held, *rows, *merges) {
                let lost = Some((5, Some("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH")));
                let fits = match want {
                    Some(said) => {
                        seen.exit == lost
                            && seen.writes.is_empty()
                            && seen.ledger[0] == "refused"
                            && seen.refusal.as_ref().is_some_and(|r| r.contains(said))
                    }
                    None => seen.exit != lost,
                };
                if !fits {
                    wrong.push(format!("{way:?} {why}: {seen:?}"));
                }
            }
        }
        assert_eq!(wrong, Vec::<String>::new());
    }

    /// A pass over the whole table fills a column its log lost, so it is no stop.
    #[test]
    fn a_whole_pass_over_a_table_that_lost_a_column_is_not_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let mode = load::plan::LoadMode::Cdc;
        let layout = load::plan::CdcLayout::LogAndView;
        let mut plan = retyped_plan(&dir, "lost_whole", (mode, layout), "r-2");
        plan.specs[0].column_name = "v".into();
        delivered_before(&state, &plan, "db.lost_whole", "r-1", "cdc", 6);
        typed(
            &state,
            &plan,
            "r-1",
            v("text", crate::types::RivetType::Text),
        );
        typed(
            &state,
            &plan,
            "r-2",
            v("text", crate::types::RivetType::Text),
        );
        for (leg, want) in [("cdc", true), ("snapshot", false)] {
            stage_ended(&dir, "r-2", leg, 0, None);
            let id = load::renamed::HeldColumn {
                name: "id".into(),
                lays_out: false,
            };
            let fake = crate::load_tests::fake_loader(1)
                .with_kind("lost_whole", load::ObjectKind::View)
                .with_kind("lost_whole__changes", load::ObjectKind::Table)
                .with_columns("lost_whole__changes", vec![id])
                .holding("lost_whole__changes", 3);
            let (_, code) = cycle(&dir, &state, &plan, leg, fake).exit.unzip();
            let stopped = code.flatten() == Some("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH");
            assert_eq!(stopped, want, "{leg}");
        }
    }

    /// A load that folds by `id` stops with nothing written, also in a whole pass, when a table it adds to or a waiting run has rows and no `id`; not when those hold `id`, hold no row, or the export is a full one.
    #[test]
    fn rows_without_the_key_stop_every_load_that_folds_by_it() {
        use load::plan::CdcLayout::{BaseAndBuffer, LogAndView};
        use load::plan::LoadMode::{Cdc, Full, Incremental};
        const TABLE: &str = "keyless";
        const LOG: &str = "`db.keyless__changes` holds rows without it";
        const BASE: &str = "`db.keyless` holds rows without it";
        const RUN: &str = "run `r-1` holds rows without it";
        let ids: &[&str] = &["id", "v"];
        let old: &[&str] = &["was", "v"];
        let none: &[&str] = &[];
        for (why, (mode, layout), (log, base), held, (waiting, rows), want) in [
            (
                "log",
                (Incremental, LogAndView),
                (old, none),
                3,
                (ids, 2),
                Some(LOG),
            ),
            (
                "log",
                (Cdc, LogAndView),
                (old, none),
                3,
                (ids, 2),
                Some(LOG),
            ),
            (
                "base",
                (Cdc, BaseAndBuffer),
                (ids, old),
                3,
                (ids, 2),
                Some(BASE),
            ),
            (
                "run",
                (Incremental, LogAndView),
                (none, none),
                3,
                (old, 2),
                Some(RUN),
            ),
            (
                "run",
                (Cdc, LogAndView),
                (ids, none),
                3,
                (old, 2),
                Some(RUN),
            ),
            (
                "no row in the log",
                (Incremental, LogAndView),
                (old, none),
                0,
                (ids, 2),
                None,
            ),
            (
                "no row in the run",
                (Incremental, LogAndView),
                (ids, none),
                3,
                (old, 0),
                None,
            ),
            (
                "held",
                (Incremental, LogAndView),
                (ids, none),
                3,
                (ids, 2),
                None,
            ),
            ("full", (Full, LogAndView), (old, none), 3, (old, 2), None),
        ] {
            let legs = match mode {
                Incremental => vec!["incremental", "full"],
                Cdc | Full => vec![mode.ledger_str()],
            };
            for leg in legs {
                let dir = tempfile::tempdir().unwrap();
                let state = StateStore::open_in_memory().unwrap();
                let plan = retyped_plan(&dir, TABLE, (mode, layout), "r-2");
                for (run, names, rows) in [("r-1", waiting, rows), ("r-2", ids, 2)] {
                    stage_ended(&dir, run, leg, 0, None);
                    if rows == 0 {
                        stage_no_row(&dir, run);
                    }
                    state
                        .load_specs()
                        .record_load_spec(&plan.export_name, None, "", &texts(names), None, run)
                        .unwrap();
                }
                let changes = format!("{TABLE}__changes");
                let served = match base.is_empty() {
                    true => load::ObjectKind::View,
                    false => load::ObjectKind::Table,
                };
                let columns = |names: &[&str]| {
                    let column = |name: &&str| load::renamed::HeldColumn {
                        name: (*name).into(),
                        lays_out: false,
                    };
                    names.iter().map(column).collect::<Vec<_>>()
                };
                let mut fake = crate::load_tests::fake_loader(1)
                    .with_kind(TABLE, served)
                    .with_columns(&changes, columns(log))
                    .with_columns(TABLE, columns(base))
                    .holding(&changes, held)
                    .holding(TABLE, held);
                if !log.is_empty() {
                    fake = fake.with_kind(&changes, load::ObjectKind::Table);
                }
                let seen = match layout {
                    BaseAndBuffer => cdc_base_cycle(&dir, &state, &plan, "L", fake),
                    LogAndView => cycle(&dir, &state, &plan, "L", fake),
                };
                let said = |r: &String| want.is_some_and(|w| r.contains(w) && r.contains("`id`"));
                let refused = seen.refusal.as_ref().is_some_and(said)
                    && seen.exit == Some((5, Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT")))
                    && seen.writes.is_empty();
                let told = |r: &String| r.contains("rows without it");
                let any = seen.refusal.as_ref().is_some_and(told);
                assert_eq!(
                    (refused, any),
                    (want.is_some(), want.is_some()),
                    "{why} {leg}: {seen:?}"
                );
            }
        }
    }

    /// Rows that hold NULL in a column of the key stop a load when the rows were read by another key, in the table or in a waiting run, or before the key had all its columns where no run recorded one; a load by the key the rows were read by is not asked.
    #[test]
    fn rows_without_a_value_of_a_new_key_stop_the_load() {
        use load::plan::CdcLayout::LogAndView;
        use load::plan::LoadMode::Incremental;
        const LOG: &str = "`db.rekeyed2__changes` holds rows without it";
        const RUN: &str = "run `r-1` holds rows without it";
        let ids: &[&str] = &["id", "v"];
        for (why, (columns, key), log_null, (waiting, part_null), want) in [
            ("another key", (ids, "v"), true, ("id", false), Some(LOG)),
            ("no NULL", (ids, "v"), false, ("id", false), None),
            ("a wider key", (ids, "id v"), true, ("id", false), Some(LOG)),
            ("the same key", (ids, "id"), true, ("id", true), None),
            ("letter case", (ids, "ID"), true, ("ID", true), None),
            ("an older rivet", (ids, ""), true, ("id", false), None),
            (
                "an older rivet, before the column",
                (&["v"][..], ""),
                true,
                ("id", false),
                Some(LOG),
            ),
            ("a waiting run", (ids, "id"), false, ("v", true), Some(RUN)),
            ("a full waiting run", (ids, "id"), false, ("v", false), None),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = retyped_plan(&dir, "rekeyed2", (Incremental, LogAndView), "r-1");
            let recorded = |run: &str, columns: &[&str], key: &str| {
                let marked = |c: crate::state::LoadSpecColumn| {
                    c.marked_read_by(&key.split(' ').map(String::from).collect::<Vec<_>>())
                };
                let columns: Vec<_> = texts(columns).into_iter().map(marked).collect();
                state
                    .load_specs()
                    .record_load_spec(&plan.export_name, None, "", &columns, None, run)
                    .unwrap();
            };
            delivered_before(&state, &plan, "db.rekeyed2", "r-0", "incremental", 3);
            recorded("r-0", columns, key);
            stage_ended(&dir, "r-1", "incremental", 0, None);
            recorded("r-1", ids, waiting);
            let second = if part_null { None } else { Some("b") };
            stage_values(&dir, "r-1", &[("id", [Some("a"), second])]);
            let held = |name: &&str| load::renamed::HeldColumn {
                name: (*name).into(),
                lays_out: false,
            };
            let fake = crate::load_tests::fake_loader(1)
                .with_kind("rekeyed2", load::ObjectKind::View)
                .with_kind("rekeyed2__changes", load::ObjectKind::Table)
                .with_columns("rekeyed2__changes", ids.iter().map(held).collect())
                .holding("rekeyed2__changes", 3)
                .with_nulls_in(if log_null { &["id"] } else { &[] });
            let seen = cycle(&dir, &state, &plan, "L", fake);
            let refused = seen.exit == Some((5, Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT")))
                && seen.writes.is_empty();
            let said = |text: &str| seen.refusal.as_ref().is_some_and(|r| r.contains(text));
            match want {
                Some(text) => assert!(refused && said(text) && said("`id`"), "{why}: {seen:?}"),
                None => assert!(!said("rows without it"), "{why}: {seen:?}"),
            }
        }
    }

    /// The warehouse is asked about the key only when the loaded rows were read by another one or no run told how they were read.
    #[test]
    fn a_load_by_the_recorded_key_asks_the_warehouse_nothing_about_it() {
        use load::plan::CdcLayout::LogAndView;
        use load::plan::LoadMode::Incremental;
        const TABLE: &str = "recorded";
        let (ids, other): (&[&str], &[&str]) = (&["id", "v"], &["v"]);
        let mut others = None;
        for (why, (columns, key), asked) in [
            ("the same key", (ids, "id"), false),
            ("an older rivet, every column", (ids, ""), false),
            ("an older rivet, no columns", (&[], ""), true),
            ("another key", (ids, "v"), true),
            ("before the column", (other, ""), true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = retyped_plan(&dir, TABLE, (Incremental, LogAndView), "r-1");
            let recorded = |run: &str, columns: &[&str], key: &str| {
                let key = [key.to_string()];
                let columns: Vec<_> = (texts(columns).into_iter())
                    .map(|c| c.marked_read_by(&key))
                    .collect();
                let specs = state.load_specs();
                specs
                    .record_load_spec(&plan.export_name, None, "", &columns, None, run)
                    .unwrap();
            };
            delivered_before(&state, &plan, "db.recorded", "r-0", "incremental", 3);
            recorded("r-0", columns, key);
            stage_ended(&dir, "r-1", "incremental", 0, None);
            recorded("r-1", ids, "id");
            let held = |name: &&str| load::renamed::HeldColumn {
                name: (*name).into(),
                lays_out: false,
            };
            let probes = std::rc::Rc::new(std::cell::Cell::new(0));
            let seen_by = probes.clone();
            let fake = crate::load_tests::fake_loader(1)
                .with_kind(TABLE, load::ObjectKind::View)
                .with_kind("recorded__changes", load::ObjectKind::Table)
                .with_columns("recorded__changes", ids.iter().map(held).collect())
                .holding("recorded__changes", 3)
                .counting(move |_| seen_by.set(seen_by.get() + 1));
            let seen = cycle(&dir, &state, &plan, "L", fake);
            assert!(seen.refusal.is_none(), "{why}: {seen:?}");
            let of_others = *others.get_or_insert(probes.get());
            assert_eq!(probes.get() > of_others, asked, "{why}");
        }
    }

    /// What a run recorded is read from the state once per load, also where it recorded nothing.
    #[test]
    fn a_load_reads_the_record_of_a_run_once() {
        use load::plan::{CdcLayout::LogAndView, LoadMode::Incremental};
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = plan_of(&dir, "once", Incremental, LogAndView);
        let record = |names: &[&str]| {
            let (export, columns) = (&plan.export_name, texts(names));
            let specs = state.load_specs();
            specs
                .record_load_spec(export, None, "", &columns, None, "r-1")
                .unwrap();
        };
        let held = |specs: &load::run_specs::RunSpecs<'_>, run: &str| {
            specs.of_run(run).unwrap().map(|s| s.columns.len())
        };
        let runs = [(String::new(), crate::load_tests::run_manifest("r-1", "p"))];
        let target = crate::state::TargetTable::from("db.once");
        let read = || load::run_specs::RunSpecs::new(&plan, &state, &target, (&runs, false));
        let before = read();
        assert_eq!(held(&before, "r-1"), None);
        record(&["id"]);
        assert_eq!(held(&before, "r-1"), None, "asked once");
        let first = read();
        assert_eq!(held(&first, "r-1"), Some(1));
        record(&["id", "v"]);
        assert_eq!(held(&first, "r-1"), Some(1), "asked once");
        assert_eq!(held(&read(), "r-1"), Some(2));
    }

    /// A run read by one key and loaded by another leaves the key its rows were folded by on record; other runs, and change streams, keep the key they were read by.
    #[test]
    fn the_key_a_load_folded_by_is_the_one_on_record() {
        use load::plan::CdcLayout::LogAndView;
        use load::plan::LoadMode::{Cdc, Incremental};
        for (mode, leg, read, want) in [
            (Incremental, "incremental", "v", "id"),
            (Incremental, "incremental", "id", "id"),
            (Cdc, "cdc", "id v", "id v"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = retyped_plan(&dir, "folded", (mode, LogAndView), "r-1");
            let key: Vec<String> = read.split(' ').map(String::from).collect();
            let marked = texts(&["id", "v"]);
            let columns: Vec<_> = marked.into_iter().map(|c| c.marked_read_by(&key)).collect();
            let specs = state.load_specs();
            for run in ["r-1", "r-2"] {
                specs
                    .record_load_spec(&plan.export_name, None, "", &columns, None, run)
                    .unwrap();
            }
            stage_ended(&dir, "r-1", leg, 0, None);
            stage_values(&dir, "r-1", &[("id", [Some("a"), Some("b")])]);
            let seen = cycle(&dir, &state, &plan, "L", crate::load_tests::fake_loader(1));
            assert!(seen.refusal.is_none(), "{seen:?}");
            let key_of = |run: &str| {
                let spec = specs.load_spec_of_run(&plan.export_name, None, run);
                spec.unwrap().unwrap().read_key().unwrap().join(" ")
            };
            assert_eq!(key_of("r-1"), want, "{read}");
            assert_eq!(key_of("r-2"), read, "another run is left as it was");
        }
    }

    /// Two columns the target takes for one stop every load with nothing written, also when only a waiting older run has both; a target that tells them apart takes them.
    #[test]
    fn two_columns_of_one_name_stop_the_load_where_the_target_takes_them_for_one() {
        const TABLE: &str = "one_name";
        const BOTH: &[&str] = &["id", "v", "V"];
        let seen = |folds: bool, planned: &[&str], waiting: &[&str]| {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let (mode, layout) = (
                load::plan::LoadMode::Incremental,
                load::plan::CdcLayout::LogAndView,
            );
            let mut plan = retyped_plan(&dir, TABLE, (mode, layout), "r-2");
            let spec = plan.specs[0].clone();
            plan.specs = planned
                .iter()
                .map(|name| {
                    let mut spec = spec.clone();
                    spec.column_name = (*name).into();
                    spec
                })
                .collect();
            for (i, (run, names)) in [("r-1", waiting), ("r-2", planned)].iter().enumerate() {
                stage_ended(
                    &dir,
                    run,
                    mode.ledger_str(),
                    u32::try_from(i).unwrap(),
                    None,
                );
                state
                    .load_specs()
                    .record_load_spec(&plan.export_name, None, "", &texts(names), None, run)
                    .unwrap();
            }
            ["L1", "L2"].map(|id| {
                let fake = crate::load_tests::fake_loader(1);
                let fake = match folds {
                    true => fake.that_folds_column_names(),
                    false => fake,
                };
                cycle(&dir, &state, &plan, id, fake)
            })
        };
        for (planned, waiting) in [(BOTH, BOTH), (&["id", "v"][..], BOTH)] {
            for c in seen(true, planned, waiting) {
                let (exit, code) = c.exit.unwrap();
                assert_eq!((exit, code), (1, Some("RIVET_LOAD_TARGET_COLLISION")));
                let said = c.refusal.unwrap();
                assert!(
                    said.contains("the columns `v` and `V`, which are one column in `db.one_name`"),
                    "{said}"
                );
                assert!(said.contains("set a new `destination.prefix`"), "{said}");
                assert!(c.writes.is_empty(), "{:?}", c.writes);
            }
        }
        let collides = |c: &Cycle| {
            let code = c.exit.as_ref().and_then(|(_, code)| *code);
            code == Some("RIVET_LOAD_TARGET_COLLISION")
        };
        assert!(!seen(false, BOTH, BOTH).iter().any(collides), "told apart");
        let apart: &[&str] = &["id", "v"];
        assert!(
            !seen(true, apart, &["id", "V"]).iter().any(collides),
            "renamed"
        );
    }

    /// A column the last load did not have is compared with the newest load that had it, while a table of the warehouse still has the column or the warehouse does not say.
    #[test]
    fn a_column_added_again_is_compared_with_the_last_load_that_had_it() {
        use crate::types::RivetType::{Date, Interval, Text};
        const TABLE: &str = "type_again";
        let stopped = |held: Option<&str>| {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let layout = load::plan::CdcLayout::LogAndView;
            let mode = load::plan::LoadMode::Cdc;
            let plan = retyped_plan(&dir, TABLE, (mode, layout), "r-3");
            let target = format!("db.{TABLE}");
            for (run, of) in [
                ("r-1", v("interval", Interval)),
                ("r-2", Some(("w", "date", Date))),
            ] {
                delivered_before(&state, &plan, &target, run, "cdc", 6);
                typed(&state, &plan, run, of);
            }
            stage_ended(&dir, "r-3", mode.ledger_str(), 0, None);
            typed(&state, &plan, "r-3", v("text", Text));
            let log = format!("{TABLE}__changes");
            let mut fake = crate::load_tests::fake_loader(1)
                .with_kind(TABLE, load::ObjectKind::View)
                .with_kind(&log, load::ObjectKind::Table)
                .holding(&log, 3);
            if let Some(name) = held {
                let column = load::renamed::HeldColumn {
                    name: name.into(),
                    lays_out: false,
                };
                fake = fake.with_columns(&log, vec![column]);
            }
            let (_, code) = cycle(&dir, &state, &plan, "L", fake).exit.unzip();
            code.flatten() == Some("RIVET_LOAD_COLUMN_TYPE_CHANGED")
        };
        assert!(stopped(Some("v")), "the log still has it");
        assert!(stopped(None), "the warehouse does not say");
        assert!(!stopped(Some("w")), "the tables were made without it");
    }

    /// Text of another source type stops a load, waiting or loaded, where the source declares its types, and not where the type is what the values of the moment tell.
    #[test]
    fn a_source_type_no_source_declared_stops_no_load() {
        use crate::types::RivetType::String;
        const TABLE: &str = "type_told";
        let stopped = |declares: bool, loaded: bool| {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let (mode, layout) = (load::plan::LoadMode::Cdc, load::plan::CdcLayout::LogAndView);
            let mut plan = retyped_plan(&dir, TABLE, (mode, layout), "r-2");
            plan.declares_types = declares;
            match loaded {
                true => delivered_before(&state, &plan, &format!("db.{TABLE}"), "r-1", "cdc", 6),
                false => stage_ended(&dir, "r-1", mode.ledger_str(), 0, None),
            }
            stage_ended(&dir, "r-2", mode.ledger_str(), 1, None);
            typed(&state, &plan, "r-1", v("mixed", String));
            typed(&state, &plan, "r-2", v("number", String));
            let log = format!("{TABLE}__changes");
            let fake = crate::load_tests::fake_loader(1)
                .with_kind(TABLE, load::ObjectKind::View)
                .with_kind(&log, load::ObjectKind::Table)
                .holding(&log, 3);
            let (_, code) = cycle(&dir, &state, &plan, "L", fake).exit.unzip();
            code.flatten() == Some("RIVET_LOAD_COLUMN_TYPE_CHANGED")
        };
        for loaded in [false, true] {
            assert!(stopped(true, loaded), "declared, loaded: {loaded}");
            assert!(!stopped(false, loaded), "told by values, loaded: {loaded}");
        }
    }

    /// A column the source renamed is followed by its type: the same one is no stop, another one is told under the new name, loaded or waiting.
    #[test]
    fn a_renamed_column_is_compared_under_its_new_name() {
        use crate::types::RivetType::{self, Date, Interval, Text};
        let seen = |loaded: Option<RivetType>, waiting: RivetType, now: RivetType| {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let layout = load::plan::CdcLayout::LogAndView;
            let plan = retyped_plan(
                &dir,
                "type_renamed",
                (load::plan::LoadMode::Cdc, layout),
                "r-2",
            );
            delivered_before(&state, &plan, "db.type_renamed", "r-0", "full", 6);
            typed(&state, &plan, "r-0", loaded.map(|t| ("v", "s", t)));
            stage_ended(&dir, "r-1", "cdc", 1, None);
            typed(&state, &plan, "r-1", Some(("v", "s", waiting)));
            stage_ended(&dir, "r-2", "cdc", 2, Some(("v", "w")));
            typed(&state, &plan, "r-2", Some(("w", "s", now)));
            let fake = crate::load_tests::fake_loader(1)
                .with_kind("type_renamed", load::ObjectKind::View)
                .with_kind("type_renamed__changes", load::ObjectKind::Table)
                .holding("type_renamed__changes", 3);
            let said = cycle(&dir, &state, &plan, "L1", fake).refusal;
            said.unwrap_or_default()
        };
        assert!(!seen(Some(Text), Text, Text).contains("wrote column"));
        let waiting = seen(None, Date, Text);
        assert!(
            waiting.contains("run r-1 wrote column `w` as date (s), now it is text (s)"),
            "{waiting}"
        );
        let held = seen(Some(Interval), Text, Text);
        assert!(
            held.contains("the table holds column `w` loaded as interval (s), now it is text (s)"),
            "{held}"
        );
    }

    /// The way on names the tables to drop and, per mode, what delivers the whole table again.
    #[test]
    fn the_stop_over_a_changed_type_names_the_way_on_of_each_mode() {
        use crate::types::RivetType::{Date, Text};
        use load::plan::LoadMode::{Cdc, Incremental};
        let runs = [v("date", Date), v("text", Text)];
        for (mode, again) in [
            (
                Incremental,
                "set a new `destination.prefix` for this export, not one inside the old prefix, then run `rivet state reset",
            ),
            (
                Cdc,
                "give the export `cdc.initial: snapshot` if it has neither that nor `cdc.backfill:`, then set a new `destination.prefix`",
            ),
        ] {
            let layout = load::plan::CdcLayout::LogAndView;
            let cycles =
                cycles_after_a_type_change("type_way_on", (mode, layout), None, [0, 0], &runs);
            let said = cycles[0].refusal.clone().unwrap_or_default();
            assert!(said.contains(again), "{said}");
            assert!(said.contains("Nothing was written"), "{said}");
            assert!(
                said.contains(
                    "drop `db.type_way_on__changes` and `db.type_way_on` where they exist"
                ),
                "{said}"
            );
        }
    }

    /// A CDC plan of `layout` for the table `rekeyed`.
    fn rekeyed(
        layout: load::plan::CdcLayout,
    ) -> impl FnOnce(&tempfile::TempDir) -> load::plan::LoadPlan {
        move |dir| plan_of(dir, "rekeyed", load::plan::LoadMode::Cdc, layout)
    }

    /// Runs that recorded another key than the loaded one, or than each other, stop the load on every cycle in both layouts, with nothing written.
    #[test]
    fn a_changed_source_key_stops_a_stream_load_on_every_cycle() {
        use load::plan::CdcLayout::{BaseAndBuffer, LogAndView};
        let (id, two): (&[&str], &[&str]) = (&["id"], &["id", "code"]);
        let mut wrong = Vec::new();
        for layout in [LogAndView, BaseAndBuffer] {
            for (why, loaded, rows, runs) in [
                ("after a load", Some(id), [3, 3], &[("cdc", Some(two))][..]),
                (
                    "between two waiting runs",
                    None,
                    [0, 0],
                    &[("cdc", Some(id)), ("cdc", Some(two))][..],
                ),
                (
                    "beside a run without a key",
                    None,
                    [0, 0],
                    &[("cdc", Some(id)), ("cdc", None), ("cdc", Some(two))][..],
                ),
                (
                    "a new baseline over a full log",
                    Some(id),
                    [3, 3],
                    &[("full", Some(two))][..],
                ),
            ] {
                for seen in cycles_after_a_key_change(rekeyed(layout), loaded, rows, runs) {
                    let coded = seen.exit == Some((5, Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT")));
                    let said = "PRIMARY KEY of the source table of `db.rekeyed` changed from (id) to (id, code)";
                    let told = seen.refusal.as_ref().is_some_and(|r| r.contains(said));
                    let kept = seen.typed && seen.writes.is_empty() && seen.ledger[0] == "refused";
                    if !(coded && told && kept) {
                        wrong.push(format!("{layout:?} {why}: {seen:?}"));
                    }
                }
            }
        }
        assert_eq!(wrong, Vec::<String>::new());
    }

    /// A key that is the same, unknown, declared in the config, or changed over a table that keeps no older row is no stop.
    #[test]
    fn a_stream_load_under_one_key_is_not_stopped() {
        use load::plan::CdcLayout::{self, BaseAndBuffer, LogAndView};
        let (id, two, turned): (&[&str], &[&str], &[&str]) =
            (&["id"], &["id", "code"], &["code", "id"]);
        let declared = |layout: CdcLayout| {
            move |dir: &tempfile::TempDir| {
                let mut plan = rekeyed(layout)(dir);
                plan.load.pk = load::plan::KeyColumns::Columns(vec!["id".into()]);
                plan
            }
        };
        let flagged = |dir: &tempfile::TempDir| load::plan::LoadPlan {
            deleted_flag: true,
            ..rekeyed(BaseAndBuffer)(dir)
        };
        let stopped = |cycles: Vec<Cycle>| {
            cycles.into_iter().any(|c| {
                c.refusal
                    .is_some_and(|r| r.contains("PRIMARY KEY of the source table"))
            })
        };
        let changed = &[("cdc", Some(two))][..];
        for layout in [LogAndView, BaseAndBuffer] {
            for (why, loaded, rows, runs) in [
                (
                    "another order",
                    Some(two),
                    [3, 3],
                    &[("cdc", Some(turned))][..],
                ),
                ("no recorded key", Some(id), [3, 3], &[("cdc", None)][..]),
                ("no loaded key", None, [3, 3], changed),
                ("emptied tables", Some(id), [0, 0], changed),
                ("nothing new", Some(id), [3, 3], &[][..]),
            ] {
                let seen = cycles_after_a_key_change(rekeyed(layout), loaded, rows, runs);
                assert!(!stopped(seen), "{layout:?} {why}");
            }
            let seen = cycles_after_a_key_change(declared(layout), Some(id), [3, 3], changed);
            assert!(!stopped(seen), "{layout:?} a declared key");
        }
        let seen = cycles_after_a_key_change(rekeyed(LogAndView), Some(id), [3, 0], changed);
        assert!(!stopped(seen), "a view over an emptied log");
        let incremental = |dir: &tempfile::TempDir| {
            plan_of(
                dir,
                "rekeyed",
                load::plan::LoadMode::Incremental,
                LogAndView,
            )
        };
        let seen = cycles_after_a_key_change(incremental, Some(id), [3, 3], changed);
        assert!(!stopped(seen), "no stream");
        for (leg, rows, with_flag, want) in [
            ("full", [3, 0], true, false),
            ("full", [3, 3], true, true),
            ("full", [3, 0], false, true),
            ("cdc", [3, 0], true, true),
        ] {
            let runs = &[(leg, Some(two))][..];
            let seen = match with_flag {
                true => cycles_after_a_key_change(flagged, Some(id), rows, runs),
                false => cycles_after_a_key_change(rekeyed(BaseAndBuffer), Some(id), rows, runs),
            };
            assert_eq!(
                stopped(seen),
                want,
                "{leg} over a base, {rows:?} {with_flag}"
            );
        }
    }

    /// A key column the source renamed is the same key, loaded or waiting.
    #[test]
    fn a_renamed_key_column_is_not_a_changed_key() {
        let seen = |key: &[&str]| {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = rekeyed(load::plan::CdcLayout::LogAndView)(&dir);
            delivered_before(&state, &plan, "db.rekeyed", "r-0", "full", 6);
            keyed(&state, &plan, "r-0", Some(&["code"]));
            stage_ended(&dir, "r-1", "cdc", 1, None);
            keyed(&state, &plan, "r-1", Some(&["code"]));
            stage_ended(&dir, "r-2", "cdc", 2, Some(("code", "tag")));
            keyed(&state, &plan, "r-2", Some(key));
            let fake = crate::load_tests::fake_loader(1)
                .with_kind("rekeyed", load::ObjectKind::View)
                .with_kind("rekeyed__changes", load::ObjectKind::Table)
                .holding("rekeyed__changes", 3);
            let said = cycle(&dir, &state, &plan, "L1", fake).refusal;
            said.unwrap_or_default()
        };
        assert!(!seen(&["tag"]).contains("PRIMARY KEY"));
        assert!(
            seen(&["id"]).contains("changed from (tag) to (id)"),
            "{}",
            seen(&["id"])
        );
    }

    /// A stream is merged only by columns its rows were read by: a wider `load.pk` stops every cycle and a compact with nothing written, a narrower one loads.
    #[test]
    fn a_stream_is_not_loaded_by_a_key_its_rows_were_not_read_by() {
        use load::plan::CdcLayout::{BaseAndBuffer, LogAndView};
        let (id, two): (&[&str], &[&str]) = (&["id"], &["ID", "code"]);
        let mut wrong = Vec::new();
        for layout in [LogAndView, BaseAndBuffer] {
            for (why, mode, loaded, waiting, held, pk, want) in [
                ("widened after a load", "cdc", id, two, 3, two, Some("(id)")),
                (
                    "widened over waiting runs",
                    "cdc",
                    two,
                    id,
                    3,
                    two,
                    Some("(id)"),
                ),
                ("another key", "cdc", id, id, 3, &["tag"], Some("(id)")),
                ("narrowed", "cdc", two, two, 3, id, None),
                ("the same", "cdc", two, two, 3, two, None),
                ("unknown", "cdc", &[], &[], 3, two, None),
                ("emptied tables", "cdc", id, two, 0, two, None),
            ] {
                let dir = tempfile::tempdir().unwrap();
                let state = StateStore::open_in_memory().unwrap();
                let mut plan = rekeyed(layout)(&dir);
                plan.table = "reread".into();
                plan.pk = pk.iter().map(ToString::to_string).collect();
                plan.load.pk = load::plan::KeyColumns::Columns(plan.pk.clone());
                delivered_before(&state, &plan, "db.reread", "r-0", "full", 6);
                read_by(&state, &plan, "r-0", loaded);
                stage_ended(&dir, "r-1", mode, 1, None);
                read_by(&state, &plan, "r-1", waiting);
                let served = match layout.compacts() {
                    true => load::ObjectKind::Table,
                    false => load::ObjectKind::View,
                };
                for cycle_id in ["L1", "L2"] {
                    let fake = crate::load_tests::fake_loader(1)
                        .with_kind("reread", served)
                        .with_kind("reread__changes", load::ObjectKind::Table)
                        .holding("reread", held)
                        .holding("reread__changes", held);
                    let seen = match layout.compacts() {
                        true => cdc_base_cycle(&dir, &state, &plan, cycle_id, fake),
                        false => cycle(&dir, &state, &plan, cycle_id, fake),
                    };
                    let said = seen.refusal.as_deref().unwrap_or_default();
                    let keyed = said.contains("rows of it were read by the key");
                    let right = match want {
                        None => !keyed,
                        Some(was) => {
                            seen.exit == Some((5, Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT")))
                                && seen.typed
                                && seen.writes.is_empty()
                                && said.contains(&format!("read by the key {was}."))
                                && said.contains("set `pk: [id]`") == (loaded == id)
                        }
                    };
                    if !right {
                        wrong.push(format!("{layout:?} {why}: {seen:?}"));
                    }
                }
            }
        }
        assert_eq!(wrong, Vec::<String>::new());
    }

    /// An incremental export hands over whole rows, so a `load.pk` its runs were not read by is the config's own choice while every row has a value for it.
    #[test]
    fn an_incremental_load_takes_a_key_its_runs_were_not_read_by() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = rekeyed(load::plan::CdcLayout::LogAndView)(&dir);
        plan.mode = load::plan::LoadMode::Incremental;
        plan.table = "rechosen".into();
        plan.pk = vec!["id".into(), "code".into()];
        plan.load.pk = load::plan::KeyColumns::Columns(plan.pk.clone());
        delivered_before(&state, &plan, "db.rechosen", "r-0", "incremental", 6);
        read_by(&state, &plan, "r-0", &["id"]);
        stage_ended(&dir, "r-1", "incremental", 1, None);
        let full = [Some("1"), Some("2")];
        stage_values(&dir, "r-1", &[("id", full), ("code", full)]);
        read_by(&state, &plan, "r-1", &["id"]);
        let fake = crate::load_tests::fake_loader(1)
            .with_kind("rechosen", load::ObjectKind::View)
            .with_kind("rechosen__changes", load::ObjectKind::Table)
            .holding("rechosen__changes", 3);
        let seen = cycle(&dir, &state, &plan, "L1", fake);
        assert_eq!(seen.refusal, None, "{seen:?}");
        assert!(!seen.writes.is_empty(), "{seen:?}");
    }

    /// A renamed column of the read key is the same column, and runs with no column in common name no key to go back to.
    #[test]
    fn a_read_key_follows_a_rename_and_names_only_a_key_all_runs_share() {
        let said = |keys: [&[&str]; 3], pk: &str| {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let mut plan = rekeyed(load::plan::CdcLayout::LogAndView)(&dir);
            plan.table = "respelt".into();
            plan.pk = vec![pk.into()];
            plan.load.pk = load::plan::KeyColumns::Columns(plan.pk.clone());
            delivered_before(&state, &plan, "db.respelt", "r-0", "full", 6);
            stage_ended(&dir, "r-1", "cdc", 1, None);
            stage_ended(&dir, "r-2", "cdc", 2, Some(("code", "tag")));
            for (run, key) in ["r-0", "r-1", "r-2"].into_iter().zip(keys) {
                read_by(&state, &plan, run, key);
            }
            let fake = crate::load_tests::fake_loader(1)
                .with_kind("respelt", load::ObjectKind::View)
                .with_kind("respelt__changes", load::ObjectKind::Table)
                .holding("respelt__changes", 3);
            let refused = cycle(&dir, &state, &plan, "L1", fake).refusal;
            refused.unwrap_or_default()
        };
        let renamed = said([&["code"], &["code"], &["tag"]], "tag");
        assert!(!renamed.contains("read by the key"), "{renamed}");
        let apart = said([&["id"], &["code"], &["tag"]], "new");
        assert!(apart.contains("read by the key (id), (tag)."), "{apart}");
        assert!(!apart.contains("To keep the table"), "{apart}");
    }

    /// `rivet compact` merges only by the key its loaded rows were read under.
    #[test]
    fn a_compact_waits_for_the_load_that_carries_a_changed_key() {
        let state = StateStore::open_in_memory().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut plan = rekeyed(load::plan::CdcLayout::BaseAndBuffer)(&dir);
        let target = crate::state::TargetTable::from("db.rekeyed");
        let refused = |plan: &load::plan::LoadPlan, state| {
            let out = load::key_change::refuse_merge_by_another_key(
                plan,
                &load::run_specs::RunSpecs::new(plan, state, &target, (&[], false)),
                &target,
            );
            out.err().map(|e| {
                assert!(e.is::<load::Refused>(), "{e:#}");
                (crate::error::classify_exit(&e), format!("{e:#}"))
            })
        };
        assert_eq!(refused(&plan, &state), None, "nothing loaded yet");
        delivered_before(&state, &plan, "db.rekeyed", "r-0", "full", 6);
        keyed(&state, &plan, "r-0", Some(&["id"]));
        assert_eq!(refused(&plan, &state), None, "the loaded key");
        plan.pk = vec!["id".into(), "code".into()];
        let (exit, said) = refused(&plan, &state).expect("another key");
        assert_eq!(exit, 5);
        assert!(
            said.contains("under the key (id), and the merge would be keyed by (id, code)"),
            "{said}"
        );
        plan.load.pk = load::plan::KeyColumns::Columns(plan.pk.clone());
        assert_eq!(refused(&plan, &state), None, "a declared key");
        read_by(&state, &plan, "r-0", &["id"]);
        let (exit, said) = refused(&plan, &state).expect("a wider declared key");
        assert_eq!(exit, 5);
        assert!(
            said.contains("under the key (id), and the merge would be keyed by (id, code)"),
            "{said}"
        );
        plan.pk = vec!["ID".into()];
        assert_eq!(refused(&plan, &state), None, "the key they were read by");
    }

    /// A key written in the config changes too once the rows carry the type of one of its columns: the load and the merge stop.
    #[test]
    fn a_written_key_that_gains_the_type_of_its_column_is_a_changed_key() {
        let id = recorded("_id", "number");
        let typed = [
            recorded("_id", "mixed"),
            recorded("_id_type", "type of _id"),
        ];
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = plan_of(
            &dir,
            "typed_key",
            load::plan::LoadMode::Cdc,
            load::plan::CdcLayout::BaseAndBuffer,
        );
        plan.load.pk = load::plan::KeyColumns::Columns(vec!["_id".into()]);
        plan.pk = vec!["_id".into()];
        let export = plan.export_name.clone();
        let ran = |run: &str, columns: &[crate::state::LoadSpecColumn]| {
            let key = Some(&["_id".to_string()][..]);
            let specs = state.load_specs();
            specs
                .record_load_spec(&export, None, "", columns, key, run)
                .unwrap();
        };
        let target = crate::state::TargetTable::from("db.typed_key");
        let merge = |plan: &load::plan::LoadPlan| {
            let out = load::key_change::refuse_merge_by_another_key(
                plan,
                &load::run_specs::RunSpecs::new(plan, &state, &target, (&[], false)),
                &target,
            );
            out.err().map(|e| format!("{e:#}"))
        };
        delivered_before(&state, &plan, "db.typed_key", "r-0", "full", 6);
        ran("r-0", std::slice::from_ref(&id));
        assert_eq!(merge(&plan), None);
        stage_ended(&dir, "r-1", "cdc", 1, None);
        ran("r-1", &typed);
        plan.pk = vec!["_id".into(), "_id_type".into()];
        let merged = merge(&plan).expect("another key");
        assert!(
            merged.contains("under the key (_id), and the merge would be keyed by (_id, _id_type)"),
            "{merged}"
        );
        let fake = crate::load_tests::fake_loader(1)
            .with_kind("typed_key", load::ObjectKind::Table)
            .with_kind("typed_key__changes", load::ObjectKind::Table)
            .holding("typed_key", 3);
        let said = cycle(&dir, &state, &plan, "L1", fake).refusal;
        let said = said.unwrap_or_default();
        assert!(
            said.contains("changed from (_id) to (_id, _id_type)"),
            "{said}"
        );
    }

    /// A new baseline cannot flag the rows of a base that has no column of the new key: the load stops before it writes, and again on the next cycle.
    #[test]
    fn a_baseline_under_a_key_the_base_does_not_hold_is_stopped_before_any_write() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = load::plan::LoadPlan {
            deleted_flag: true,
            ..rekeyed(load::plan::CdcLayout::BaseAndBuffer)(&dir)
        };
        let ran = |run: &str, key: &[&str]| {
            let columns: Vec<_> = key.iter().map(|name| recorded(name, "text")).collect();
            let key: Vec<_> = key.iter().map(ToString::to_string).collect();
            let (export, specs) = (&plan.export_name, state.load_specs());
            specs
                .record_load_spec(export, None, "", &columns, Some(&key), run)
                .unwrap();
        };
        delivered_before(&state, &plan, "db.rekeyed", "r-0", "full", 6);
        ran("r-0", &["id"]);
        stage_ended(&dir, "r-1", "full", 1, None);
        ran("r-1", &["id", "code"]);
        for load_id in ["L1", "L2"] {
            let fake = crate::load_tests::fake_loader(1)
                .with_kind("rekeyed", load::ObjectKind::Table)
                .with_kind("rekeyed__changes", load::ObjectKind::Table)
                .holding("rekeyed", 3);
            let seen = cdc_base_cycle(&dir, &state, &plan, load_id, fake);
            let coded = Some((5, Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT")));
            assert_eq!(seen.exit, coded, "{load_id}: {seen:?}");
            assert!(seen.writes.is_empty(), "{load_id}: {seen:?}");
        }
    }

    /// Rows delivered while no load was keyed hold `_id` values of many types untold: a load keyed on it stops for waiting and for loaded ones, and goes on under `pk: none`, over empty tables and beside the column that tells them apart.
    #[test]
    fn a_load_keyed_on_a_column_of_many_types_is_stopped() {
        use load::plan::KeyColumns::{self, Auto, Columns};
        let (many, one) = (recorded("_id", "mixed"), recorded("_id", "string"));
        let typed = vec![many.clone(), recorded("_id_type", "type of _id")];
        let stopped = |pk: KeyColumns, loaded: &[_], waiting: &[_], rows: u64| {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let mut plan = rekeyed(load::plan::CdcLayout::LogAndView)(&dir);
            plan.load.pk = pk;
            let ran = |run: &str, columns: &[crate::state::LoadSpecColumn]| {
                let key = Some(&["_id".to_string()][..]);
                let (export, specs) = (&plan.export_name, state.load_specs());
                specs
                    .record_load_spec(export, None, "", columns, key, run)
                    .unwrap();
            };
            delivered_before(&state, &plan, "db.rekeyed", "r-0", "full", 6);
            ran("r-0", loaded);
            stage_ended(&dir, "r-1", "cdc", 1, None);
            ran("r-1", waiting);
            let fake = crate::load_tests::fake_loader(1)
                .with_kind("rekeyed", load::ObjectKind::View)
                .with_kind("rekeyed__changes", load::ObjectKind::Table)
                .holding("rekeyed__changes", rows);
            let seen = cycle(&dir, &state, &plan, "L1", fake);
            let said =
                "keeps one row per `_id`, and the rows to merge were delivered while no load";
            let told = seen.refusal.is_some_and(|r| r.contains(said));
            assert!(!told || seen.writes.is_empty() && seen.exit.is_some_and(|e| e.0 == 5));
            told
        };
        let (many, one) = (vec![many], vec![one]);
        let written = || Columns(vec!["_id".into()]);
        assert!(stopped(written(), &one, &many, 3), "waiting");
        assert!(stopped(Auto, &one, &many, 3), "waiting, a recorded key");
        assert!(stopped(written(), &many, &one, 3), "loaded");
        assert!(!stopped(written(), &many, &one, 0), "loaded and emptied");
        assert!(!stopped(KeyColumns::None, &many, &many, 3), "no key");
        assert!(!stopped(written(), &typed, &typed, 3), "told apart");
        assert!(!stopped(written(), &one, &one, 3), "one type");
    }

    /// The first pass or baseline that delivers the table again, a table that is there, and earlier runs still staged beside the new one are all loaded.
    #[test]
    fn a_load_that_brings_the_whole_table_is_not_stopped_by_a_missing_one() {
        use load::ObjectKind::Table;
        use load::plan::{CdcLayout, LoadMode};
        let at = "2026-08-22T00:00:00Z";
        for case in [
            "first pass",
            "keyset pass from the first key",
            "earlier run still staged",
            "table there",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = plan_of(&dir, "back", LoadMode::Incremental, CdcLayout::LogAndView);
            delivered_before(&state, &plan, "was.back", "r-0", "incremental", 6);
            let mut fake = crate::load_tests::fake_loader(1);
            match case {
                "first pass" => stage_incremental_run(&dir, "r-1", at, None),
                "keyset pass from the first key" => {
                    stage_keyset_run(&dir, "r-1", at, Some(true));
                }
                "earlier run still staged" => {
                    stage_incremental_run(&dir, "r-0", "2026-08-21T00:00:00Z", None);
                    stage_incremental_run(&dir, "r-1", at, Some("6"));
                }
                _ => {
                    stage_incremental_run(&dir, "r-1", at, Some("6"));
                    fake = fake.with_kind("back__changes", Table);
                    loaded_before(&state, "db.back");
                }
            }
            let seen = incremental_cycle(&dir, &state, &plan, "L1", fake);
            assert!(
                !seen.writes.is_empty()
                    && seen
                        .exit
                        .is_none_or(|(_, code)| code != Some("RIVET_LOAD_TARGET_MISSING")),
                "{case}: {seen:?}"
            );
        }
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = base_plan(&dir, "again");
        delivered_before(&state, &plan, "db.again", "r-0", "keyset", 6);
        stage_empty_baseline(&dir, "r-base");
        let seen = cdc_base_cycle(&dir, &state, &plan, "L1", crate::load_tests::fake_loader(0));
        assert_eq!(
            (seen.refusal, seen.writes),
            (None, vec!["materialize again".to_string()]),
            "a new baseline builds the base again"
        );
    }

    /// A keyset run that continued from a stored cursor, or does not say where it began, carries only what is new, so a missing table stops it.
    #[test]
    fn a_missing_table_stops_a_keyset_run_that_is_not_known_to_be_whole() {
        use load::plan::{CdcLayout, LoadMode};
        for from_first_key in [Some(false), None] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = plan_of(&dir, "paged", LoadMode::Incremental, CdcLayout::LogAndView);
            delivered_before(&state, &plan, "db.paged", "r-0", "keyset", 6);
            stage_keyset_run(&dir, "r-1", "2026-08-22T00:00:00Z", from_first_key);
            let fake = crate::load_tests::fake_loader(1);
            let seen = incremental_cycle(&dir, &state, &plan, "L1", fake);
            assert_eq!(
                (seen.exit, seen.writes),
                (Some((5, Some("RIVET_LOAD_TARGET_MISSING"))), vec![]),
                "{from_first_key:?}"
            );
        }
    }

    /// A first load of runs that do not record where they began: read from the first key they make the table, in both layouts; past an earlier run they are refused; where nothing tells, they are loaded with a note and never taken as the base.
    #[test]
    fn a_first_load_tells_apart_runs_that_do_not_record_where_they_began() {
        use load::plan::{CdcLayout, LoadMode};
        let missing = Some((5, Some("RIVET_LOAD_TARGET_MISSING")));
        let (start, later, range) = ("keyset_start", "keyset_456fc3181822c68e", "pk_w0_0");
        for (case, low, page, recorded_end, refused_in) in [
            ("from the first key", Some("1"), start, None, [false, false]),
            (
                "ranges with no lower bound",
                None,
                range,
                None,
                [false, false],
            ),
            ("past a key", Some("6"), later, None, [true, true]),
            (
                "ranges past a recorded end",
                Some("6"),
                range,
                Some("6"),
                [true, true],
            ),
            (
                "ranges past another end",
                Some("6"),
                range,
                Some("5"),
                [false, true],
            ),
            (
                "ranges past an unknown key",
                Some("6"),
                range,
                None,
                [false, true],
            ),
        ] {
            for (layout, refused) in [CdcLayout::LogAndView, CdcLayout::BaseAndBuffer]
                .into_iter()
                .zip(refused_in)
            {
                let dir = tempfile::tempdir().unwrap();
                let state = StateStore::open_in_memory().unwrap();
                let plan = plan_of(&dir, "old", LoadMode::Incremental, layout);
                stage_old_keyset_run(&dir, "r-1", low, page);
                if let Some(end) = recorded_end {
                    let row = crate::state::MetricRow {
                        export_name: "orders".into(),
                        run_id: "r-0".into(),
                        status: "success".into(),
                        cursor_max: Some(end.into()),
                        ..Default::default()
                    };
                    state.metrics().record_metric_full(&row).unwrap();
                }
                let fake = crate::load_tests::fake_loader(1);
                let seen = incremental_cycle(&dir, &state, &plan, "L1", fake);
                let stopped = (seen.exit == missing, seen.writes.is_empty());
                assert_eq!(stopped, (refused, refused), "{case} {layout:?}: {seen:?}");
            }
        }
    }

    /// An empty baseline whose stream already filled a buffer is not healed into an empty base once that buffer is gone too.
    #[test]
    fn a_base_and_buffer_both_gone_are_not_replaced_by_an_empty_base() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = base_plan(&dir, "both");
        delivered_before(&state, &plan, "db.both", "r-base", "keyset", 0);
        delivered_before(&state, &plan, "db.both", "r-stream", "cdc", 7);
        let seen = cdc_base_cycle(&dir, &state, &plan, "L1", crate::load_tests::fake_loader(0));
        assert_eq!(
            (seen.exit, seen.writes),
            (Some((5, Some("RIVET_LOAD_TARGET_MISSING"))), vec![])
        );
    }

    /// Stage an incremental run: a whole-table pass without `cursor_low`, a delta with one.
    fn stage_incremental_run(
        dir: &tempfile::TempDir,
        run: &str,
        at: &str,
        cursor_low: Option<&str>,
    ) {
        let extraction = serde_json::json!({
            "strategy": "incremental",
            "cursor_column": "id",
            "cursor_low": cursor_low,
            "cursor_high": "9",
        });
        stage_run_over(dir, run, at, extraction);
    }

    /// Stage a keyset run as rivet writes one: its bounds, no cursor column, and where it began.
    fn stage_keyset_run(
        dir: &tempfile::TempDir,
        run: &str,
        at: &str,
        from_first_key: Option<bool>,
    ) {
        let extraction = serde_json::json!({
            "strategy": "keyset",
            "cursor_low": "6",
            "cursor_high": "9",
            "from_first_key": from_first_key,
        });
        stage_run_over(dir, run, at, extraction);
    }

    /// Stage a keyset run as rivet 0.34 wrote one: its one part is named after its `page`, and nothing says where it began.
    fn stage_old_keyset_run(dir: &tempfile::TempDir, run: &str, low: Option<&str>, page: &str) {
        let extraction = serde_json::json!({
            "strategy": "keyset",
            "cursor_low": low,
            "cursor_high": "9",
        });
        let part = format!("orders_{run}_{page}.parquet");
        stage_part_over(dir, run, "2026-08-22T00:00:00Z", extraction, &part);
    }

    /// Stage a run of one part whose manifest holds `extraction`.
    fn stage_run_over(dir: &tempfile::TempDir, run: &str, at: &str, extraction: serde_json::Value) {
        stage_part_over(dir, run, at, extraction, &format!("part-{run}.parquet"));
    }

    /// Stage a run of the one part `part` whose manifest holds `extraction`.
    fn stage_part_over(
        dir: &tempfile::TempDir,
        run: &str,
        at: &str,
        extraction: serde_json::Value,
        part: &str,
    ) {
        let mut m = live_only_decisions::success_manifest(run, part);
        m.mode = "incremental".into();
        m.started_at = at.into();
        m.source.extraction = Some(serde_json::from_value(extraction).unwrap());
        live_only_decisions::write_at(
            dir,
            &format!("p/manifest-{run}.json"),
            &serde_json::to_vec(&m).unwrap(),
        );
        live_only_decisions::write_at(dir, &format!("p/{part}"), b"x");
    }

    /// A plan of `mode` and `layout` for `table`, with one column and nothing staged.
    fn plan_of(
        dir: &tempfile::TempDir,
        table: &str,
        mode: load::plan::LoadMode,
        layout: load::plan::CdcLayout,
    ) -> load::plan::LoadPlan {
        let mut plan = cdc_plan(dir, table);
        plan.mode = mode;
        plan.layout = layout;
        plan.specs = crate::load_tests::spec_ok();
        plan.pk = vec!["id".into()];
        plan.cursor_column = Some("id".into());
        plan
    }

    /// Make `target` rivet's own: an earlier load of it is on the ledger.
    fn loaded_before(state: &StateStore, target: &str) {
        let mut earlier = ctx(state, "L0");
        earlier.target = target.into();
        earlier.record_success(&["r-0".to_string()], 1);
    }

    /// One cycle of the load the plan's mode asks for, wired as `load_one*` wire it, over `fake`.
    fn cycle(
        dir: &tempfile::TempDir,
        state: &StateStore,
        plan: &load::plan::LoadPlan,
        load_id: &str,
        fake: crate::load_tests::FakeLoader,
    ) -> Cycle {
        use load::plan::LoadMode;
        let writes = fake.writes();
        let target = format!("db.{}", plan.table);
        let mut job = cdc_job(dir, state, plan);
        job.load_id = load_id;
        job.mode = plan.mode;
        job.loader = Box::new(fake);
        let pk = ["id".to_string()];
        let out = execute_load(
            job,
            |_| {},
            |loader, _, inputs, _| -> Result<(u64, ())> {
                let (table, specs, uris) = (&plan.table, &plan.specs, &inputs.uris);
                let rows = match plan.mode {
                    LoadMode::Full => {
                        load::run_load(loader, table, specs, uris, None, inputs.ownership.clone())?
                            .rows_loaded
                    }
                    LoadMode::Incremental => {
                        load::run_load_incremental(
                            load::Append {
                                loader,
                                table,
                                specs,
                                uris,
                                pk: &pk,
                                expected_delta: None,
                                ownership: inputs.ownership.clone(),
                                outranks_held: false,
                                renames: &Default::default(),
                            },
                            "id",
                            false,
                        )?
                        .rows_appended
                    }
                    LoadMode::Cdc => {
                        load::run_load_cdc(
                            load::Append {
                                loader,
                                table,
                                specs,
                                uris,
                                pk: &pk,
                                expected_delta: plan
                                    .load
                                    .cleanup_source
                                    .then_some(inputs.integrity.file_rows),
                                ownership: inputs.ownership.clone(),
                                outranks_held: false,
                                renames: &Default::default(),
                            },
                            crate::config::SourceType::Mysql,
                            false,
                        )?
                        .rows_appended
                    }
                };
                Ok((rows, ()))
            },
            |_, (), _| {},
        );
        Cycle::observed(out.err(), &writes, state, &target)
    }

    /// A plan of `mode` for `table`, with one column and one staged run.
    fn staged_plan(
        dir: &tempfile::TempDir,
        table: &str,
        mode: load::plan::LoadMode,
    ) -> load::plan::LoadPlan {
        let mut plan = cdc_plan(dir, table);
        plan.mode = mode;
        plan.specs = crate::load_tests::spec_ok();
        plan.pk = vec!["id".into()];
        plan.cursor_column = Some("id".into());
        stage_run(dir, "r-1", mode.ledger_str());
        plan
    }

    const DIALECTS: [&dyn crate::load::target::Warehouse; 3] = [
        &crate::bigquery::BigQuery,
        &crate::snowflake::Snowflake,
        &crate::clickhouse::ClickHouse,
    ];

    /// A view at `<table>` or a `<table>__changes` this ledger has no record of is refused on every cycle and never written.
    #[test]
    fn an_append_refuses_a_foreign_view_or_log_on_every_cycle_and_writes_nothing() {
        use load::ObjectKind::{Table, View};
        use load::plan::LoadMode;
        let mut wrong = Vec::new();
        for (d, dialect) in DIALECTS.into_iter().enumerate() {
            for (mode, tag) in [(LoadMode::Incremental, "inc"), (LoadMode::Cdc, "cdc")] {
                for (case, at_table, at_log) in [
                    ("view", Some(View), None),
                    ("view_and_log", Some(View), Some(Table)),
                    ("log", None, Some(Table)),
                ] {
                    let dir = tempfile::tempdir().unwrap();
                    let state = StateStore::open_in_memory().unwrap();
                    let table = format!("foreign_{tag}_{case}_{d}");
                    let log = format!("{table}__changes");
                    let plan = staged_plan(&dir, &table, mode);
                    let fake = || {
                        let mut f = crate::load_tests::fake_loader(1).speaking(dialect);
                        if let Some(kind) = at_table {
                            f = f.with_kind(&table, kind);
                        }
                        if let Some(kind) = at_log {
                            f = f.with_kind(&log, kind).with_rows(&log, 7);
                        }
                        f
                    };
                    let first = cycle(&dir, &state, &plan, "L1", fake());
                    let second = cycle(&dir, &state, &plan, "L2", fake());
                    let refused = |c: &Cycle| {
                        c.stopped_saying("no record of a successful rivet load")
                            && c.next == load::Ownership::Foreign
                            && c.exit == Some((5, Some("RIVET_LOAD_TARGET_NOT_RIVETS")))
                    };
                    let freed = crate::load_tests::fake_loader(1).speaking(dialect);
                    let third = cycle(&dir, &state, &plan, "L3", freed);
                    let landed = [format!("append {table}"), format!("view {table}")];
                    if !(refused(&first)
                        && refused(&second)
                        && first.refusal == second.refusal
                        && third.refusal.is_none()
                        && third.writes == landed)
                    {
                        wrong.push((
                            dialect,
                            tag,
                            case,
                            [first.refusal, second.refusal, third.refusal],
                            [first.writes, second.writes, third.writes],
                        ));
                    }
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "(dialect, mode, what stands at the target, refusals of cycles 1-3, writes of cycles 1-3): {wrong:#?}"
        );
    }

    /// The production incremental closure refuses the same foreign names, cycle after cycle.
    #[test]
    fn the_incremental_load_refuses_foreign_names_under_both_layouts_on_every_cycle() {
        use load::ObjectKind::{Table, View};
        use load::plan::{CdcLayout, LoadMode};
        let mut wrong = Vec::new();
        for (layout, tag) in [
            (CdcLayout::LogAndView, "view"),
            (CdcLayout::BaseAndBuffer, "base"),
        ] {
            for (case, at_table, at_log) in [
                (
                    "object",
                    Some(if tag == "view" { View } else { Table }),
                    None,
                ),
                ("log", None, Some(Table)),
            ] {
                let dir = tempfile::tempdir().unwrap();
                let state = StateStore::open_in_memory().unwrap();
                let table = format!("inc_foreign_{tag}_{case}");
                let log = format!("{table}__changes");
                let plan = plan_of(&dir, &table, LoadMode::Incremental, layout);
                stage_incremental_run(&dir, "r-delta", "2026-08-21T00:00:00Z", Some("3"));
                let fake = || {
                    let mut f = crate::load_tests::fake_loader(1);
                    if let Some(kind) = at_table {
                        f = f.with_kind(&table, kind);
                    }
                    if let Some(kind) = at_log {
                        f = f.with_kind(&log, kind);
                    }
                    f
                };
                let first = incremental_cycle(&dir, &state, &plan, "L1", fake());
                let second = incremental_cycle(&dir, &state, &plan, "L2", fake());
                let refused = |c: &Cycle| {
                    c.stopped_saying("no record of a successful rivet load")
                        && c.next == load::Ownership::Foreign
                        && c.exit == Some((5, Some("RIVET_LOAD_TARGET_NOT_RIVETS")))
                };
                if !(refused(&first) && refused(&second) && first.refusal == second.refusal) {
                    wrong.push((tag, case, first, second));
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "(layout, what stands there, cycles): {wrong:#?}"
        );
    }

    /// A whole-table load writes `<table>` only.
    #[test]
    fn a_whole_table_load_asks_about_the_table_and_never_about_the_log() {
        use load::ObjectKind::Table;
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = staged_plan(&dir, "full_beside_log", load::plan::LoadMode::Full);
        let beside = crate::load_tests::fake_loader(1).with_kind("full_beside_log__changes", Table);
        let landed = cycle(&dir, &state, &plan, "L1", beside);
        assert_eq!(
            (landed.refusal, landed.writes, landed.ledger, landed.next),
            (
                None,
                vec!["materialize full_beside_log".to_string()],
                vec!["success".to_string()],
                load::Ownership::Own
            ),
            "(refusal, warehouse writes, ledger, next ownership)"
        );

        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = staged_plan(&dir, "full_foreign", load::plan::LoadMode::Full);
        let foreign = cycle(
            &dir,
            &state,
            &plan,
            "L1",
            crate::load_tests::fake_loader(1).with_kind("full_foreign", Table),
        );
        assert_eq!(
            (foreign.refusal.as_deref(), foreign.exit, foreign.writes),
            (
                Some(
                    "refusing to overwrite `db.full_foreign`: it exists, and this state DB's \
                     load ledger has no record of a successful rivet load into it — it may hold \
                     someone else's data, or what a first rivet load that never completed left \
                     behind (such a load consumed no run, so the next load delivers its rows \
                     again), or what rivet loaded before this state was put back from an older \
                     copy (then `rivet state reset -c <config> --export <name>` and `rivet run` \
                     deliver the whole table again for the next load). Drop or rename it, or load into another table"
                ),
                Some((5, Some("RIVET_LOAD_TARGET_NOT_RIVETS"))),
                vec![]
            ),
            "(refusal, (exit, code), warehouse writes)"
        );
    }

    /// Only a leg that landed in this load makes the names rivet's own for the next leg.
    #[test]
    fn a_landed_leg_and_only_that_makes_the_next_leg_rivets_own() {
        use load::Ownership::{Foreign, Own, Unreadable};
        assert_eq!(ownership_after_leg(0, Foreign), Foreign);
        assert_eq!(ownership_after_leg(0, Unreadable), Unreadable);
        assert_eq!(ownership_after_leg(1, Foreign), Own);
        assert_eq!(ownership_after_leg(2, Unreadable), Own);
    }

    /// A first load whose whole-table leg and deltas arrive together still lands both.
    #[test]
    fn a_first_load_lands_its_table_and_then_its_buffer_in_one_cycle() {
        use load::plan::{CdcLayout, LoadMode};
        let landed = |table: &str| {
            (
                None,
                vec![format!("materialize {table}"), format!("append {table}")],
                load::Ownership::Own,
            )
        };
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = plan_of(
            &dir,
            "first_cdc_base",
            LoadMode::Cdc,
            CdcLayout::BaseAndBuffer,
        );
        stage_run(&dir, "r-base", "full");
        stage_run(&dir, "r-stream", "cdc");
        let c = cdc_base_cycle(&dir, &state, &plan, "L1", crate::load_tests::fake_loader(1));
        assert_eq!((c.refusal, c.writes, c.next), landed("first_cdc_base"));

        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = plan_of(
            &dir,
            "first_inc_base",
            LoadMode::Incremental,
            CdcLayout::BaseAndBuffer,
        );
        stage_incremental_run(&dir, "r-whole", "2026-08-21T00:00:00Z", None);
        stage_incremental_run(&dir, "r-delta", "2026-08-22T00:00:00Z", Some("3"));
        let c = incremental_cycle(&dir, &state, &plan, "L1", crate::load_tests::fake_loader(1));
        assert_eq!((c.refusal, c.writes, c.next), landed("first_inc_base"));
    }

    /// A keyset run from the first key lands as the base and the later runs as its buffer; under log+view every keyset run is appended to the log, as before.
    #[test]
    fn a_keyset_pass_from_the_first_key_builds_the_base_of_a_base_and_buffer_load() {
        use load::plan::{CdcLayout, LoadMode};
        for (layout, want) in [
            (
                CdcLayout::BaseAndBuffer,
                vec!["materialize paged", "append paged"],
            ),
            (CdcLayout::LogAndView, vec!["append paged"]),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = plan_of(&dir, "paged", LoadMode::Incremental, layout);
            stage_keyset_run(&dir, "r-1", "2026-08-21T00:00:00Z", Some(true));
            stage_keyset_run(&dir, "r-2", "2026-08-22T00:00:00Z", Some(false));
            let rows = if want.len() == 2 { 1 } else { 2 };
            let fake = crate::load_tests::fake_loader(rows);
            let seen = incremental_cycle(&dir, &state, &plan, "L1", fake);
            assert_eq!(seen.refusal, None, "{layout:?}");
            assert!(
                want.iter().all(|w| seen.writes.iter().any(|s| s == w))
                    && seen.writes.iter().any(|w| w.starts_with("materialize"))
                        == (layout == CdcLayout::BaseAndBuffer),
                "{layout:?}: {seen:?}"
            );
        }
    }

    /// A first load that holds no run known to be whole is refused before a write where a base must exist, with or without a ledger row, and loads once the base is there.
    #[test]
    fn changes_without_a_base_are_refused_before_a_write() {
        use load::ObjectKind::{Absent, Table};
        use load::plan::{CdcLayout, LoadMode};
        type Stage = fn(&tempfile::TempDir);
        let staged: [(&str, Stage); 3] = [
            ("keyset past a cursor", |d| {
                stage_keyset_run(d, "r-1", "2026-08-22T00:00:00Z", Some(false));
            }),
            ("keyset of an older rivet", |d| {
                stage_keyset_run(d, "r-1", "2026-08-22T00:00:00Z", None);
            }),
            ("incremental delta", |d| {
                stage_incremental_run(d, "r-1", "2026-08-22T00:00:00Z", Some("3"));
            }),
        ];
        for (name, stage) in staged {
            for (base, exit, writes) in [
                (Absent, Some((5, Some("RIVET_LOAD_TARGET_MISSING"))), 0),
                (Table, None, 1),
            ] {
                let dir = tempfile::tempdir().unwrap();
                let state = StateStore::open_in_memory().unwrap();
                let plan = plan_of(
                    &dir,
                    "nobase",
                    LoadMode::Incremental,
                    CdcLayout::BaseAndBuffer,
                );
                stage(&dir);
                loaded_before(&state, "db.nobase");
                let fake = crate::load_tests::fake_loader(1).with_kind("nobase", base);
                let seen = incremental_cycle(&dir, &state, &plan, "L1", fake);
                assert_eq!(
                    (seen.exit, seen.writes.len()),
                    (exit, writes),
                    "{name} {base:?}: {seen:?}"
                );
            }
        }
    }

    /// A stream's changes without a base are refused before a write, with both ways on named; with the base there, or with a baseline beside them, they load.
    #[test]
    fn a_stream_without_a_base_is_refused_before_a_write() {
        use load::ObjectKind::{Absent, Table};
        let missing = Some((5, Some("RIVET_LOAD_TARGET_MISSING")));
        for (baseline, base, exit, writes) in [
            (false, Absent, missing, vec![]),
            (false, Table, None, vec!["append nosnap"]),
            (
                true,
                Absent,
                None,
                vec!["materialize nosnap", "append nosnap"],
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = base_plan(&dir, "nosnap");
            if baseline {
                stage_run(&dir, "r-base", "full");
            }
            stage_run(&dir, "r-stream", "cdc");
            loaded_before(&state, "db.nosnap");
            let fake = crate::load_tests::fake_loader(1).with_kind("nosnap", base);
            let seen = cdc_base_cycle(&dir, &state, &plan, "L1", fake);
            assert_eq!(
                (seen.exit, &seen.writes),
                (exit, &writes.iter().map(|w| w.to_string()).collect()),
                "baseline={baseline} {base:?}: {seen:?}"
            );
            if exit == missing {
                assert!(
                    seen.refusal.as_deref().is_some_and(|said| {
                        said.contains("`cdc.initial: snapshot`")
                            && said.contains("`load.layout: log_view`")
                    }),
                    "{seen:?}"
                );
            }
        }
    }

    /// The whole-table pass of an incremental base-and-buffer load stops on a stale buffer as a refusal, on every cycle.
    #[test]
    fn an_incremental_pass_over_a_stale_buffer_is_journaled_as_a_refusal_on_every_cycle() {
        use load::ObjectKind::Table;
        use load::plan::{CdcLayout, LoadMode};
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let (table, log) = ("inc_stale", "inc_stale__changes");
        let plan = plan_of(&dir, table, LoadMode::Incremental, CdcLayout::BaseAndBuffer);
        stage_incremental_run(&dir, "r-whole", "2026-08-21T00:00:00Z", None);
        loaded_before(&state, "db.inc_stale");
        let mut seen = Vec::new();
        for load_id in ["L1", "L2"] {
            let fake = crate::load_tests::fake_loader(1)
                .with_kind(table, Table)
                .with_kind(log, Table)
                .with_rows(log, 5);
            let c = incremental_cycle(&dir, &state, &plan, load_id, fake);
            seen.push((
                c.typed,
                c.writes,
                c.ledger[0].clone(),
                c.refusal
                    .is_some_and(|m| m.contains("refusing to land a whole-table pass")),
            ));
        }
        let stop = (true, Vec::<String>::new(), "refused".to_string(), true);
        assert_eq!(seen, [stop.clone(), stop]);
    }

    /// A base name that is a VIEW stops every leg of a base-and-buffer load with the coded conflict before a write, on every cycle.
    #[test]
    fn a_view_under_the_base_name_stops_every_load_leg_with_the_coded_conflict() {
        use load::ObjectKind::View;
        use load::plan::{CdcLayout, LoadMode};
        let conflict = Some((5, Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT")));
        type Leg = fn(&tempfile::TempDir, &StateStore, &load::plan::LoadPlan) -> Cycle;
        let legs: [(&str, Leg); 4] = [
            ("inc_whole", |d, s, p| {
                stage_incremental_run(d, "r1", "2026-08-21T00:00:00Z", None);
                incremental_cycle(
                    d,
                    s,
                    p,
                    "L1",
                    crate::load_tests::fake_loader(1).with_kind(&p.table, View),
                )
            }),
            ("inc_delta", |d, s, p| {
                stage_incremental_run(d, "r1", "2026-08-22T00:00:00Z", Some("3"));
                incremental_cycle(
                    d,
                    s,
                    p,
                    "L1",
                    crate::load_tests::fake_loader(1).with_kind(&p.table, View),
                )
            }),
            ("cdc_baseline", |d, s, p| {
                stage_run(d, "r1", "full");
                cdc_base_cycle(
                    d,
                    s,
                    p,
                    "L1",
                    crate::load_tests::fake_loader(1).with_kind(&p.table, View),
                )
            }),
            ("cdc_stream", |d, s, p| {
                stage_run(d, "r1", "cdc");
                cdc_base_cycle(
                    d,
                    s,
                    p,
                    "L1",
                    crate::load_tests::fake_loader(1).with_kind(&p.table, View),
                )
            }),
        ];
        for (table, run_leg) in legs {
            let mode = if table.starts_with("inc") {
                LoadMode::Incremental
            } else {
                LoadMode::Cdc
            };
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = plan_of(&dir, table, mode, CdcLayout::BaseAndBuffer);
            let c = run_leg(&dir, &state, &plan);
            assert!(
                c.stopped_saying("refusing to load `db.") && c.exit == conflict,
                "{table}: {c:#?}"
            );
            assert!(
                c.refusal
                    .as_deref()
                    .is_some_and(|m| m.contains("`load.layout: log_view`")),
                "{table}: the remedy is named: {c:#?}"
            );

            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = plan_of(&dir, table, mode, CdcLayout::LogAndView);
            let c = run_leg(&dir, &state, &plan);
            assert!(
                c.exit != conflict,
                "{table}: the view of a changelog+view layout is not refused: {c:#?}"
            );
        }
    }

    /// A part that vanishes between the ledger read and the write stops the load as a refusal.
    #[test]
    fn a_stop_between_the_ledger_read_and_the_write_is_journaled_as_a_refusal() {
        use load::plan::{CdcLayout, LoadMode};
        let vanishing = |dir: &tempfile::TempDir, run: &str| {
            let part = dir.path().join(format!("p/part-{run}.parquet"));
            crate::load_tests::fake_loader(1).probing(move |_| {
                let _ = std::fs::remove_file(&part);
            })
        };
        let mut seen = Vec::new();

        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = plan_of(
            &dir,
            "gone_cdc_base",
            LoadMode::Cdc,
            CdcLayout::BaseAndBuffer,
        );
        stage_run(&dir, "r-base", "full");
        seen.push(cdc_base_cycle(
            &dir,
            &state,
            &plan,
            "L1",
            vanishing(&dir, "r-base"),
        ));

        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = plan_of(
            &dir,
            "gone_cdc_stream",
            LoadMode::Cdc,
            CdcLayout::BaseAndBuffer,
        );
        stage_run(&dir, "r-stream", "cdc");
        seen.push(cdc_base_cycle(
            &dir,
            &state,
            &plan,
            "L1",
            vanishing(&dir, "r-stream"),
        ));

        for (table, run, cursor_low, layout) in [
            ("gone_inc_whole", "r-whole", None, CdcLayout::BaseAndBuffer),
            (
                "gone_inc_delta",
                "r-delta",
                Some("3"),
                CdcLayout::LogAndView,
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let plan = plan_of(&dir, table, LoadMode::Incremental, layout);
            if cursor_low.is_some() {
                stage_incremental_run(&dir, "r-first", "2026-08-20T00:00:00Z", None);
            }
            stage_incremental_run(&dir, run, "2026-08-21T00:00:00Z", cursor_low);
            seen.push(incremental_cycle(
                &dir,
                &state,
                &plan,
                "L1",
                vanishing(&dir, run),
            ));
        }

        for c in &seen {
            assert!(
                c.stopped_saying("part") && c.next == load::Ownership::Foreign,
                "a stop before the write, journaled as one: {c:#?}"
            );
        }
        assert_eq!(seen.len(), 4);
    }

    /// The stale-buffer stop over a base this ledger never loaded is journaled as a refusal, and the base is still refused after the operator drops the buffer as the text says.
    #[test]
    fn a_stale_buffer_refusal_does_not_make_a_foreign_base_rivets_own() {
        use load::ObjectKind::Table;
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let (table, log, target) = (
            "stale_foreign",
            "stale_foreign__changes",
            "db.stale_foreign",
        );
        let mut plan = staged_plan(&dir, table, load::plan::LoadMode::Cdc);
        plan.layout = load::plan::CdcLayout::BaseAndBuffer;
        stage_run(&dir, "r-base", "full");
        let pk = ["id".to_string()];
        let run = |load_id: &'static str, fake: crate::load_tests::FakeLoader| {
            let writes = fake.writes();
            let mut job = cdc_job(&dir, &state, &plan);
            job.load_id = load_id;
            job.loader = Box::new(fake);
            let err = load_one_cdc_base(job, &pk, false).map(|_| ()).err();
            (
                err.as_ref().map(|e| format!("{e:#}")).unwrap_or_default(),
                writes.borrow().clone(),
                statuses(&state, target)[0].clone(),
                ownership_of(&state, &target.into(), "load"),
            )
        };
        let buffered = crate::load_tests::fake_loader(1)
            .with_kind(table, Table)
            .with_kind(log, Table)
            .with_rows(log, 5);
        let (_, writes, journaled, next) = run("L1", buffered);
        let dropped = crate::load_tests::fake_loader(1).with_kind(table, Table);
        let (said, rewrites, _, after) = run("L2", dropped);
        let second = match said.contains("no record of a successful rivet load") {
            true => "refused as foreign".to_string(),
            false => format!("not refused as foreign: {said:?}, wrote {rewrites:?}"),
        };
        assert_eq!(
            (journaled.as_str(), next, writes, second.as_str(), after),
            (
                "refused",
                load::Ownership::Foreign,
                vec![],
                "refused as foreign",
                load::Ownership::Foreign
            ),
            "(cycle-1 ledger status, ownership after it, cycle-1 writes, cycle-2 outcome, \
             ownership after cycle 2)"
        );
    }

    /// The same stop over rivet's own base is journaled as a refusal too, and repeats.
    #[test]
    fn a_stale_buffer_over_rivets_own_base_is_journaled_as_a_refusal_on_every_cycle() {
        use load::ObjectKind::Table;
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let (table, log, target) = ("stale_own", "stale_own__changes", "db.stale_own");
        let mut plan = staged_plan(&dir, table, load::plan::LoadMode::Cdc);
        plan.layout = load::plan::CdcLayout::BaseAndBuffer;
        stage_run(&dir, "r-base", "full");
        let mut earlier = ctx(&state, "L0");
        earlier.target = target.into();
        earlier.record_success(&["r-0".to_string()], 1);
        let pk = ["id".to_string()];
        let mut seen = Vec::new();
        for load_id in ["L1", "L2"] {
            let fake = crate::load_tests::fake_loader(1)
                .with_kind(table, Table)
                .with_kind(log, Table)
                .with_rows(log, 5);
            let writes = fake.writes();
            let mut job = cdc_job(&dir, &state, &plan);
            job.load_id = load_id;
            job.loader = Box::new(fake);
            let err = load_one_cdc_base(job, &pk, false).map(|_| ()).unwrap_err();
            seen.push((
                format!("{err:#}").contains("refusing to land a whole-table pass"),
                err.is::<load::Refused>(),
                writes.borrow().clone(),
                statuses(&state, target)[0].clone(),
            ));
        }
        let stop = (true, true, Vec::<String>::new(), "refused".to_string());
        assert_eq!(
            seen,
            [stop.clone(), stop],
            "per cycle (the stale-buffer text, typed, warehouse writes, newest ledger row)"
        );
    }

    /// A load that dies at the probe deciding ownership leaves no row claiming the table, so the next load still refuses it.
    #[test]
    fn a_load_killed_while_asking_about_a_foreign_table_leaves_it_foreign() {
        use load::ObjectKind::Table;
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let (table, target) = ("killed_full", "db.killed_full");
        let plan = staged_plan(&dir, table, load::plan::LoadMode::Full);
        let dying = crate::load_tests::fake_loader(1)
            .with_kind(table, Table)
            .probing(|_| panic!("KILL: the process dies at the ownership probe"));
        let dying_cycle = || cycle(&dir, &state, &plan, "L1", dying);
        #[expect(
            clippy::disallowed_methods,
            reason = "the test catches the panic it provokes"
        )]
        let killed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(dying_cycle));
        let payload = killed.expect_err("the load was killed, it did not return");
        assert!(
            payload
                .downcast_ref::<&str>()
                .is_some_and(|s| s.starts_with("KILL")),
            "the kill, not another panic"
        );
        let left = (
            statuses(&state, target),
            ownership_of(&state, &target.into(), "load"),
        );
        let second = cycle(
            &dir,
            &state,
            &plan,
            "L2",
            crate::load_tests::fake_loader(1).with_kind(table, Table),
        );
        let refused_again = second
            .refusal
            .is_some_and(|m| m.contains("no record of a successful rivet load"));
        assert_eq!(
            (left, refused_again, second.writes, second.next),
            (
                (vec![], load::Ownership::Foreign),
                true,
                vec![],
                load::Ownership::Foreign
            ),
            "((ledger rows the killed load left, ownership the next load reads), cycle 2 \
             refused as foreign, cycle-2 writes, ownership after cycle 2)"
        );
    }

    /// A closing ledger write that fails after a foreign refusal leaves no row claiming the table either.
    #[test]
    fn a_failed_closing_write_after_a_foreign_refusal_leaves_the_table_foreign() {
        use load::ObjectKind::Table;
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let table = "unclosed_full";
        let plan = staged_plan(&dir, table, load::plan::LoadMode::Full);
        for when in ["INSERT", "UPDATE"] {
            state.exec_for_test(&format!(
                "CREATE TRIGGER closing_{when} BEFORE {when} ON load_run \
                 WHEN NEW.status <> 'writing' \
                 BEGIN SELECT RAISE(ABORT, 'state backend unavailable'); END"
            ));
        }
        let mut seen = Vec::new();
        for load_id in ["L1", "L2"] {
            let c = cycle(
                &dir,
                &state,
                &plan,
                load_id,
                crate::load_tests::fake_loader(1).with_kind(table, Table),
            );
            let refused = c
                .refusal
                .is_some_and(|m| m.contains("no record of a successful rivet load"));
            seen.push((refused, c.writes, c.ledger, c.next));
        }
        let stop = (
            true,
            Vec::<String>::new(),
            Vec::<String>::new(),
            load::Ownership::Foreign,
        );
        assert_eq!(
            seen,
            [stop.clone(), stop],
            "per cycle (refused as foreign, warehouse writes, ledger rows, next ownership)"
        );
    }

    #[test]
    fn record_failed_logs_a_failed_audit_row() {
        let s = StateStore::open_in_memory().unwrap();
        ctx(&s, "L1").record_failed(&["r1".into()]);
        let loads = s.loads().recent_loads(Some(TARGET), 10).unwrap();
        assert_eq!(loads.len(), 1);
        assert_eq!(loads[0].status, "failed");
        assert_eq!(loads[0].rows_loaded, 0);
    }

    /// Per-table fault isolation.
    #[test]
    fn several_load_failures_aggregate_instead_of_stopping_at_the_first() {
        let failures: Vec<anyhow::Error> = vec![
            test_anyhow!("boom alpha").context("load 'alpha'"),
            test_anyhow!("boom beta").context("load 'beta'"),
            test_anyhow!("boom gamma").context("load 'gamma'"),
        ];
        let text = format!(
            "{:#}",
            aggregate_load_failures(failures).expect("three failures must aggregate to an error")
        );
        assert!(
            text.contains("3 load(s) failed"),
            "the aggregate must say how many failed; got: {text}"
        );
        for t in ["alpha", "beta", "gamma"] {
            assert!(
                text.contains(t),
                "every failed table must be named — a table missing from the aggregate is one \
                 an operator never learns about; got: {text}"
            );
        }

        let one = format!(
            "{:#}",
            aggregate_load_failures(vec![test_anyhow!("boom solo").context("load 'solo'")])
                .expect("one failure is still an error")
        );
        assert!(one.contains("solo"), "got: {one}");
        assert!(
            !one.contains("load(s) failed"),
            "a single failure must surface as itself, not as a 1-of-1 aggregate; got: {one}"
        );

        assert!(
            aggregate_load_failures(Vec::new()).is_none(),
            "an empty failure set must not manufacture an error"
        );
    }

    /// Make `run` the prefix's committed run the way an extract's commit leaves it: its part, its run copy, `manifest.json` and `_SUCCESS`.
    fn commit_run(prefix: &std::path::Path, run: &str, part: &str) {
        std::fs::create_dir_all(prefix).unwrap();
        std::fs::write(prefix.join(part), b"r").unwrap();
        let manifest = live_only_decisions::success_manifest(run, part);
        let bytes = serde_json::to_vec_pretty(&manifest).unwrap();
        std::fs::write(prefix.join(crate::manifest::MANIFEST_FILENAME), &bytes).unwrap();
        std::fs::write(
            prefix.join(crate::manifest::run_unique_manifest_name(run)),
            &bytes,
        )
        .unwrap();
        std::fs::write(
            prefix.join(crate::manifest::SUCCESS_FILENAME),
            crate::manifest::success_marker_body(&bytes),
        )
        .unwrap();
    }

    fn present(prefix: &std::path::Path, name: &str) -> bool {
        prefix.join(name).exists()
    }

    fn canonical_run(prefix: &std::path::Path) -> Option<String> {
        let bytes = std::fs::read(prefix.join("manifest.json")).ok()?;
        serde_json::from_slice::<crate::manifest::RunManifest>(&bytes)
            .ok()
            .map(|m| m.run_id)
    }

    /// An extract that commits its canonical `manifest.json` and `_SUCCESS` while the warehouse jobs run keeps both through `cleanup_source`.
    #[test]
    fn a_run_committed_during_the_jobs_keeps_its_canonical_markers_through_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = cdc_plan(&dir, "orders_cleanup_race");
        plan.mode = load::plan::LoadMode::Full;
        plan.load.cleanup_source = true;
        plan.specs = crate::load_tests::spec_ok();
        let prefix = dir.path().join("p");
        finished_row(&state, "r1");
        commit_run(&prefix, "r1", "a.parquet");
        let racing = prefix.clone();
        let armed = std::rc::Rc::new(std::cell::Cell::new(false));
        let fired = std::rc::Rc::new(std::cell::Cell::new(0u32));
        let (gate, seen) = (armed.clone(), fired.clone());
        let fake = crate::load_tests::fake_loader(1).writing(move |_| {
            if gate.get() {
                seen.set(seen.get() + 1);
                commit_run(&racing, "r2", "b.parquet");
            }
        });
        let mut job = cdc_job(&dir, &state, &plan);
        job.mode = load::plan::LoadMode::Full;
        job.loader = Box::new(fake);
        execute_load(
            job,
            |_| {},
            |loader, _, inputs, _| {
                armed.set(true);
                full_leg(&plan, loader, inputs)
            },
            |_, _, _| {},
        )
        .expect("the load succeeds")
        .expect("r1 was staged");
        assert!(
            fired.get() > 0,
            "fixture is inert: r2 never committed during the load"
        );
        assert!(!present(&prefix, "a.parquet"), "r1's part is cleaned");
        assert!(
            !present(&prefix, "manifest-r1.json"),
            "r1's manifest copy is cleaned"
        );
        assert!(
            present(&prefix, "b.parquet"),
            "r2's part is not the load's to delete"
        );
        assert!(
            present(&prefix, "manifest-r2.json"),
            "r2's manifest copy survives"
        );
        assert_eq!(
            canonical_run(&prefix).as_deref(),
            Some("r2"),
            "r2's canonical manifest.json survives the cleanup of r1"
        );
        assert!(
            present(&prefix, "_SUCCESS"),
            "r2's _SUCCESS survives the cleanup of r1"
        );
    }

    /// A state whose ledger says each run of `ids` ended.
    fn state_of_ended(dir: &tempfile::TempDir, ids: &[&str]) -> StateStore {
        let state = StateStore::open_at_path(&dir.path().join("state.db")).unwrap();
        for id in ids {
            let runs = state.runs();
            runs.begin_run(id, "orders", "gs://b/p/", "2026-08-21T00:00:00Z")
                .unwrap();
            runs.finish_run(id, "success", "2026-08-21T00:01:00Z")
                .unwrap();
        }
        state
    }

    /// `cleanup_source` over `runs` (each `(id, part)`) with `writing` excluded, the way a load's cleanup runs it.
    fn clean_prefix(dir: &tempfile::TempDir, runs: &[(&str, &str)], writing: &[&str]) -> bool {
        let mut plan = cdc_plan(dir, "orders_cleanup_neighbours");
        plan.load.cleanup_source = true;
        let store = crate::destination::gcs::GcsStore::open_fs(dir.path().to_str().unwrap())
            .expect("an fs store");
        let census: Vec<_> = runs
            .iter()
            .map(|(id, part)| {
                (
                    format!("p/manifest-{id}.json"),
                    crate::load_tests::run_manifest(id, part),
                )
            })
            .collect();
        let writing = writing.iter().map(|w| w.to_string()).collect();
        let state = state_of_ended(dir, &["r1", "r2"]);
        let (cleanup, _lease) =
            cleanup_target_leased(&plan, &store, &state, &census, Some(&writing));
        load::staging::maybe_cleanup(cleanup.as_ref().map(|(s, c)| (*s, c)))
    }

    fn left_in(prefix: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(prefix)
            .map(|d| {
                d.filter_map(|e| e.ok())
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names
    }

    /// What one load of a cleanup test finds staged and which production path lands it.
    #[derive(Debug, Clone, Copy)]
    enum Staged {
        Full,
        WholePass,
        WholePassAndDelta,
        BufferedDelta,
        Stream,
        Baseline,
        BaselineAndStream,
    }

    const STAGED: [Staged; 7] = [
        Staged::Full,
        Staged::WholePass,
        Staged::WholePassAndDelta,
        Staged::BufferedDelta,
        Staged::Stream,
        Staged::Baseline,
        Staged::BaselineAndStream,
    ];

    impl Staged {
        /// Stage this shape's finished runs and return its `cleanup_source` plan for `table`, whose name the leases of one process share, and the run ids.
        fn plan(
            self,
            dir: &tempfile::TempDir,
            state: &StateStore,
            table: &str,
        ) -> (load::plan::LoadPlan, Vec<&'static str>) {
            use load::plan::{CdcLayout, LoadMode};
            let whole = |run| stage_incremental_run(dir, run, "2026-08-21T00:00:00Z", None);
            let delta = |run| stage_incremental_run(dir, run, "2026-08-22T00:00:00Z", Some("3"));
            let (mode, layout, runs) = match self {
                Self::Full => {
                    stage_run(dir, "r-1", "full");
                    (LoadMode::Full, CdcLayout::LogAndView, vec!["r-1"])
                }
                Self::WholePass => {
                    whole("r-1");
                    (LoadMode::Incremental, CdcLayout::LogAndView, vec!["r-1"])
                }
                Self::WholePassAndDelta | Self::BufferedDelta => {
                    whole("r-1");
                    delta("r-2");
                    let layout = match matches!(self, Self::BufferedDelta) {
                        true => CdcLayout::BaseAndBuffer,
                        false => CdcLayout::LogAndView,
                    };
                    (LoadMode::Incremental, layout, vec!["r-1", "r-2"])
                }
                Self::Stream => {
                    stage_run(dir, "r-1", "cdc");
                    (LoadMode::Cdc, CdcLayout::LogAndView, vec!["r-1"])
                }
                Self::Baseline => {
                    stage_run(dir, "r-1", "full");
                    (LoadMode::Cdc, CdcLayout::BaseAndBuffer, vec!["r-1"])
                }
                Self::BaselineAndStream => {
                    stage_run(dir, "r-1", "full");
                    stage_run(dir, "r-2", "cdc");
                    (LoadMode::Cdc, CdcLayout::BaseAndBuffer, vec!["r-1", "r-2"])
                }
            };
            for run in &runs {
                finished_row(state, run);
            }
            let mut plan = plan_of(dir, table, mode, layout);
            plan.gcs_prefix = format!("gs://{table}/p/");
            plan.load.cleanup_source = true;
            (plan, runs)
        }

        /// One load of this shape through its production path.
        fn load(
            self,
            dir: &tempfile::TempDir,
            state: &StateStore,
            plan: &load::plan::LoadPlan,
            load_id: &str,
            fake: crate::load_tests::FakeLoader,
        ) -> Cycle {
            match self {
                Self::Stream => cycle(dir, state, plan, load_id, fake),
                Self::Baseline | Self::BaselineAndStream => {
                    cdc_base_cycle(dir, state, plan, load_id, fake)
                }
                Self::WholePass | Self::WholePassAndDelta | Self::BufferedDelta => {
                    incremental_cycle(dir, state, plan, load_id, fake)
                }
                Self::Full => {
                    let writes = fake.writes();
                    let mut job = cdc_job(dir, state, plan);
                    job.load_id = load_id;
                    job.mode = load::plan::LoadMode::Full;
                    job.loader = Box::new(fake);
                    let out = execute_load(
                        job,
                        |_| {},
                        |loader, _, inputs, _| full_leg(plan, loader, inputs),
                        |_, _, _| {},
                    );
                    Cycle::observed(out.err(), &writes, state, &format!("db.{}", plan.table))
                }
            }
        }
    }

    /// The parts still staged under `dir`'s prefix.
    fn parts_left(dir: &tempfile::TempDir) -> usize {
        left_in(&dir.path().join("p"))
            .iter()
            .filter(|n| n.ends_with(".parquet"))
            .count()
    }

    /// A load whose ledger row is lost keeps its staged files, and once the object it left is dropped the next load delivers them all again and cleans.
    #[test]
    fn a_lost_ledger_row_keeps_the_staged_files_for_the_load_that_follows() {
        for staged in STAGED {
            for lost in ["1 = 1", "NEW.source_run_id = 'r-1'"] {
                let dir = tempfile::tempdir().unwrap();
                let state = StateStore::open_in_memory().unwrap();
                let (plan, runs) = staged.plan(&dir, &state, "lost_row");
                state.exec_for_test(&format!(
                    "CREATE TRIGGER lost BEFORE INSERT ON loaded_source_run WHEN {lost} \
                     BEGIN SELECT RAISE(ABORT, 'injected'); END;"
                ));
                let first = staged.load(&dir, &state, &plan, "L1", fake_one());
                assert_eq!(first.refusal, None, "{staged:?} [{lost}]");
                assert!(!first.writes.is_empty(), "{staged:?}: fixture is inert");
                assert_eq!(
                    parts_left(&dir),
                    runs.len(),
                    "{staged:?} [{lost}]: files the ledger does not hold as loaded were deleted"
                );
                state.exec_for_test("DROP TRIGGER lost;");
                if first.next == load::Ownership::Own {
                    continue;
                }
                let again = staged.load(&dir, &state, &plan, "L2", fake_one());
                assert_eq!(
                    (again.refusal, again.writes, again.next),
                    (None, first.writes, load::Ownership::Own),
                    "{staged:?} [{lost}]: (refusal, writes, ownership) of the load that follows"
                );
                assert_eq!(left_in(&dir.path().join("p")), Vec::<String>::new());
                let loaded = state
                    .loads()
                    .loaded_source_run_ids(&"db.lost_row".into())
                    .unwrap();
                assert_eq!(loaded.len(), runs.len(), "{staged:?}: {loaded:?}");
            }
        }
    }

    /// A load asks the state each question once, apart from who still writes under its prefix, which it asks around each listing.
    #[test]
    fn a_load_asks_the_state_each_question_once() {
        for staged in STAGED {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let (plan, _) = staged.plan(&dir, &state, "asked_once");
            for id in ["L1", "L2"] {
                let sent = StateStore::sent_by(|| {
                    staged.load(&dir, &state, &plan, id, fake_one());
                });
                let recorded = sent.iter().rposition(|sql| sql == "COMMIT").unwrap();
                let mut asked: Vec<&String> = sent[..recorded]
                    .iter()
                    .filter(|sql| sql.starts_with("SELECT") && !sql.contains("FROM run_status"))
                    .collect();
                asked.sort();
                let times = asked.len();
                asked.dedup();
                assert_eq!(times, asked.len(), "{staged:?} {id}: {sent:#?}");
            }
        }
    }

    /// The staged runs reach each of two servers with one table name, and a third that holds such a table keeps it.
    #[test]
    fn a_second_server_gets_every_staged_run_and_a_third_keeps_its_own_table() {
        for staged in STAGED {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let (mut plan, _) = staged.plan(&dir, &state, "two_servers");
            plan.load.cleanup_source = false;
            let load = |id, fake| {
                let done = staged.load(&dir, &state, &plan, id, fake);
                (done.exit, done.refusal.unwrap_or_default(), done.writes)
            };
            let first = load("L1", fake_one().at("ch-a"));
            assert_eq!(first.0, None, "{staged:?}: {}", first.1);
            assert!(!first.2.is_empty(), "{staged:?}: fixture is inert");
            let second = load("L2", fake_one().at("ch-b"));
            assert_eq!(
                second, first,
                "{staged:?}: what the second server was given"
            );
            let held = || {
                fake_one()
                    .at("ch-c")
                    .with_kind("two_servers", load::ObjectKind::Table)
            };
            for id in ["L3", "L4"] {
                let (exit, said, writes) = load(id, held());
                assert_eq!(
                    exit,
                    Some((5, Some("RIVET_LOAD_TARGET_NOT_RIVETS"))),
                    "{staged:?} {id}: {said}"
                );
                assert_eq!(writes, Vec::<String>::new(), "{staged:?} {id}");
                for part in [
                    "on the server `ch-a`, `ch-b`",
                    "not on `ch-c`",
                    "--to ch-c`",
                ] {
                    assert!(said.contains(part), "{staged:?} {id}: {said}");
                }
            }
        }
    }

    /// A fake warehouse whose every write counts one row.
    fn fake_one() -> crate::load_tests::FakeLoader {
        crate::load_tests::fake_loader(1)
    }

    /// What a load left whose ledger row was lost is refused by its true cause on every cycle, not as someone else's table.
    #[test]
    fn a_load_that_never_finished_is_refused_by_that_cause_on_every_cycle() {
        for (staged, kind) in [
            (Staged::Full, load::ObjectKind::Table),
            (Staged::WholePass, load::ObjectKind::Table),
            (Staged::WholePassAndDelta, load::ObjectKind::View),
            (Staged::Stream, load::ObjectKind::View),
            (Staged::Baseline, load::ObjectKind::Table),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let (plan, runs) = staged.plan(&dir, &state, "unfinished");
            state.exec_for_test(
                "CREATE TRIGGER lost BEFORE INSERT ON loaded_source_run \
                 BEGIN SELECT RAISE(ABORT, 'injected'); END;",
            );
            let first = staged.load(&dir, &state, &plan, "L1", fake_one());
            assert_eq!(
                (first.next, first.ledger),
                (load::Ownership::Unfinished, vec!["writing".to_string()]),
                "{staged:?}"
            );
            state.exec_for_test("DROP TRIGGER lost;");
            for load_id in ["L2", "L3"] {
                let fake = fake_one().with_kind("unfinished", kind);
                let next = staged.load(&dir, &state, &plan, load_id, fake);
                let said = next.refusal.unwrap_or_default();
                assert!(
                    said.contains("started writing and is not recorded as finished"),
                    "{staged:?} {load_id}: {said}"
                );
                assert_eq!(next.exit, Some((5, Some("RIVET_LOAD_TARGET_NOT_RIVETS"))));
                assert_eq!(
                    (next.writes.len(), parts_left(&dir)),
                    (0, runs.len()),
                    "{staged:?}"
                );
            }
        }
    }

    /// A load that lands and is recorded cleans its files on every path, and spares a run that committed while the jobs ran.
    #[test]
    fn every_path_cleans_its_own_runs_and_spares_one_committed_during_the_jobs() {
        for staged in STAGED {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let (plan, _) = staged.plan(&dir, &state, "racing_run");
            let prefix = dir.path().join("p");
            let racing = prefix.clone();
            let fake = fake_one().writing(move |_| commit_run(&racing, "r-new", "new.parquet"));
            let done = staged.load(&dir, &state, &plan, "L1", fake);
            assert_eq!(done.refusal, None, "{staged:?}");
            assert_eq!(
                left_in(&prefix),
                [
                    "_SUCCESS",
                    "manifest-r-new.json",
                    "manifest.json",
                    "new.parquet"
                ],
                "{staged:?}"
            );
        }
    }

    /// A load of a whole-table leg and a change leg keeps the first on the ledger when the second fails, and closes with the rows of the load.
    #[test]
    fn each_leg_of_a_load_is_recorded_as_it_lands() {
        for (staged, rows) in [
            (Staged::WholePassAndDelta, 1),
            (Staged::BaselineAndStream, 2),
        ] {
            for append_fails in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let state = StateStore::open_in_memory().unwrap();
                let (plan, runs) = staged.plan(&dir, &state, "two_legs");
                let fake = match append_fails {
                    true => fake_one().failing_appends(),
                    false => fake_one(),
                };
                let done = staged.load(&dir, &state, &plan, "L1", fake);
                assert_eq!(done.refusal.is_some(), append_fails, "{staged:?}");
                let mut held: Vec<String> = state
                    .loads()
                    .loaded_source_run_ids(&"db.two_legs".into())
                    .unwrap()
                    .into_iter()
                    .collect();
                held.sort();
                let (landed, closing) = match append_fails {
                    true => (&runs[..1], ("failed", 0)),
                    false => (&runs[..], ("success", rows)),
                };
                assert_eq!(held, landed, "{staged:?}, append fails: {append_fails}");
                let last = state.loads().recent_loads(Some("db.two_legs"), 1).unwrap();
                assert_eq!(
                    (last[0].status.as_str(), last[0].rows_loaded),
                    closing,
                    "{staged:?}"
                );
            }
        }
    }

    /// A run that finished only after the load read the prefix is loaded, stays unrecorded and staged, and does not hold back the cleanup of the others.
    #[test]
    fn a_run_that_finished_after_the_fetch_stays_and_the_others_are_cleaned() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let (plan, _) = Staged::Stream.plan(&dir, &state, "late_run");
        stage_run(&dir, "r-late", "cdc");
        state
            .runs()
            .begin_run_under_lease(
                "r-late",
                "orders",
                "src",
                "gs://late_run/p/",
                "2026-08-21T00:06:00Z",
            )
            .unwrap();
        let mut job = cdc_job(&dir, &state, &plan);
        job.loader = Box::new(fake_one());
        let cleaned = std::cell::Cell::new(false);
        execute_load(
            job,
            |_| {
                state
                    .runs()
                    .finish_run("r-late", "success", "2026-08-21T00:07:00Z")
                    .unwrap()
            },
            |_, _, _, _| Ok((2, ())),
            |_, (), done| cleaned.set(done),
        )
        .expect("the load succeeds");
        assert!(cleaned.get());
        assert_eq!(
            left_in(&dir.path().join("p")),
            ["manifest-r-late.json", "part-r-late.parquet"]
        );
        let loaded = state
            .loads()
            .loaded_source_run_ids(&"db.late_run".into())
            .unwrap();
        assert_eq!(loaded, ["r-1".to_string()].into());
    }

    /// A first load of changes alone is refused before any write, and the same runs land once the first pass is staged beside them.
    #[test]
    fn a_first_load_of_changes_alone_is_refused_until_the_first_pass_is_staged() {
        use load::plan::{CdcLayout, LoadMode};
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = plan_of(
            &dir,
            "tail_alone",
            LoadMode::Incremental,
            CdcLayout::LogAndView,
        );
        stage_incremental_run(&dir, "r-2", "2026-08-22T00:00:00Z", Some("3"));
        let alone = incremental_cycle(&dir, &state, &plan, "L1", fake_one());
        assert_eq!(
            (alone.exit, alone.writes),
            (Some((5, Some("RIVET_LOAD_TARGET_MISSING"))), vec![])
        );
        stage_incremental_run(&dir, "r-1", "2026-08-21T00:00:00Z", None);
        let whole = incremental_cycle(&dir, &state, &plan, "L2", fake_one());
        assert_eq!((whole.refusal, whole.next), (None, load::Ownership::Own));
        assert!(!whole.writes.is_empty(), "the second load is inert");
    }

    /// An incremental load's report says that the staged files were deleted, and only then.
    #[test]
    fn an_incremental_load_says_whether_its_files_were_deleted() {
        for staged in [Staged::WholePass, Staged::WholePassAndDelta] {
            for cleans in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let state = StateStore::open_in_memory().unwrap();
                let (mut plan, _) = staged.plan(&dir, &state, "says_cleaned");
                plan.load.cleanup_source = cleans;
                let mut job = cdc_job(&dir, &state, &plan);
                job.mode = load::plan::LoadMode::Incremental;
                job.loader = Box::new(fake_one());
                let report = load_incremental_job(job, &["id".to_string()], "id", false, false)
                    .unwrap()
                    .expect("the run loads");
                let says = match &report {
                    IncrementalReport::Table(r) => r.source_cleaned,
                    IncrementalReport::Changelog(r) => r.source_cleaned,
                };
                assert_eq!(says, cleans, "{staged:?}");
            }
        }
    }

    /// A load that fails its row count deletes nothing on any path.
    #[test]
    fn a_failed_count_keeps_the_staged_files_on_every_path() {
        for staged in STAGED {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStore::open_in_memory().unwrap();
            let (plan, runs) = staged.plan(&dir, &state, "failed_count");
            let failed = staged.load(&dir, &state, &plan, "L1", crate::load_tests::fake_loader(7));
            assert_eq!(
                failed.exit.map(|(_, code)| code),
                Some(Some("RIVET_LOAD_COUNT_MISMATCH")),
                "{staged:?}"
            );
            assert_eq!(parts_left(&dir), runs.len(), "{staged:?}");
        }
    }

    /// A cleaned run's own canonical pair still goes with it.
    #[test]
    fn a_cleaned_runs_own_canonical_markers_still_go() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("p");
        commit_run(&prefix, "r1", "a.parquet");
        assert!(clean_prefix(&dir, &[("r1", "a.parquet")], &[]));
        assert_eq!(left_in(&prefix), Vec::<String>::new());
    }

    /// A canonical pointer that already names another run at plan time is not the load's to delete.
    #[test]
    fn a_canonical_naming_another_run_stays_with_its_marker() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("p");
        commit_run(&prefix, "r1", "a.parquet");
        commit_run(&prefix, "r2", "b.parquet");
        assert!(clean_prefix(&dir, &[("r1", "a.parquet")], &[]));
        assert_eq!(
            left_in(&prefix),
            ["_SUCCESS", "b.parquet", "manifest-r2.json", "manifest.json"]
        );
    }

    /// A canonical manifest that turns unreadable after the plan is not told to name a cleaned run, so it and its marker stay.
    #[test]
    fn a_canonical_unreadable_at_delete_time_stays_with_its_marker() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("p");
        commit_run(&prefix, "r1", "a.parquet");
        let mut plan = cdc_plan(&dir, "orders_cleanup_unreadable");
        plan.load.cleanup_source = true;
        let store = crate::destination::gcs::GcsStore::open_fs(dir.path().to_str().unwrap())
            .expect("an fs store");
        let census = vec![(
            "p/manifest-r1.json".to_string(),
            crate::load_tests::run_manifest("r1", "a.parquet"),
        )];
        let state = state_of_ended(&dir, &["r1"]);
        let (cleanup, _lease) =
            cleanup_target_leased(&plan, &store, &state, &census, Some(&Default::default()));
        std::fs::write(prefix.join("manifest.json"), b"not json").unwrap();
        assert!(load::staging::maybe_cleanup(
            cleanup.as_ref().map(|(s, c)| (*s, c))
        ));
        assert_eq!(left_in(&prefix), ["_SUCCESS", "manifest.json"]);
    }

    /// A run still writing keeps its parts, its copy and the canonical pair that names it.
    #[test]
    fn a_run_still_writing_keeps_everything_it_wrote() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("p");
        commit_run(&prefix, "r1", "a.parquet");
        commit_run(&prefix, "r2", "b.parquet");
        assert!(clean_prefix(
            &dir,
            &[("r1", "a.parquet"), ("r2", "b.parquet")],
            &["r2"]
        ));
        assert_eq!(
            left_in(&prefix),
            ["_SUCCESS", "b.parquet", "manifest-r2.json", "manifest.json"]
        );
    }

    /// A legacy directory whose only record is the canonical manifest is cleaned whole.
    #[test]
    fn a_legacy_canonical_only_directory_is_cleaned_whole() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("p");
        commit_run(&prefix, "r1", "a.parquet");
        std::fs::remove_file(prefix.join("manifest-r1.json")).unwrap();
        let mut plan = cdc_plan(&dir, "orders_cleanup_legacy");
        plan.load.cleanup_source = true;
        let store = crate::destination::gcs::GcsStore::open_fs(dir.path().to_str().unwrap())
            .expect("an fs store");
        let census = vec![(
            "p/manifest.json".to_string(),
            crate::load_tests::run_manifest("r1", "a.parquet"),
        )];
        let state = state_of_ended(&dir, &["r1"]);
        let (cleanup, _lease) =
            cleanup_target_leased(&plan, &store, &state, &census, Some(&Default::default()));
        assert!(load::staging::maybe_cleanup(
            cleanup.as_ref().map(|(s, c)| (*s, c))
        ));
        assert_eq!(left_in(&prefix), Vec::<String>::new());
    }
}

/// The DECISIONS the live-only load orchestrator makes, graded offline.
mod live_only_decisions {
    use crate::destination::gcs::GcsStore;
    use crate::load;
    use crate::load::ledger::{closing_status, ledger_load_id, ledger_status};
    use crate::load::partition_budget::budgeted_uris;
    use crate::load::pin::{
        late_runs_refusal, late_runs_stop, respelled_refusal, respelled_stop,
        runs_loaded_with_the_pin, runs_older_than, skipped_runs_note,
    };
    use crate::load::staging::{
        CleanupVerdict, cleanup_target, cleanup_target_leased, cleanup_verdict, ledger_says_active,
        maybe_gc_orphans, prefix_has_active_run, prefix_is_active, still_writing,
    };
    use crate::load_tests::orchestrate;
    use crate::state::StateStore;
    use load::plan::{CdcLayout, LoadMode, LoadPlan};
    use rivet_load::facade::load::orchestrate::{
        LoadCtx, LoadInputs, LogPass, SplitRuns, active_run_note, append_passes, cdc_done_line,
        cdc_ok_line, cleanable_runs, closing_record_applies, conflicting_source_ident,
        consumable_run_ids, full_done_line, generate_run_id, needs_source_engine, no_outcome_error,
        no_success_note, prepare_load, rebaseline_stop, remaining_run_ids, require_pk,
        runs_by_pass, snapshot_over_full_table, snapshot_over_full_table_refusal,
        snapshot_over_full_table_stop, source_conflict_refusal, spec_manifest_column_drift,
        split_runs, take_table_lease, up_to_date_label, whole_pass_into_buffer_note,
        whole_table_run_joins_the_log, whole_table_run_note,
    };

    /// `ledger_status`: a `Refused` stop, however deep under context, is `refused`; anything else is `failed`.
    #[test]
    fn ledger_status_tells_a_stop_before_the_write_from_a_failure() {
        let stop = load::refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            "refusing to overwrite `p.d.t`".into(),
        );
        assert_eq!(ledger_status(&stop), "refused");
        let wrapped = load::before_write::<()>(Err(test_anyhow!("no partition statistics")))
            .unwrap_err()
            .context("loading orders");
        assert_eq!(ledger_status(&wrapped), "refused");
        assert_eq!(
            format!("{wrapped:#}"),
            "loading orders: no partition statistics",
            "the message keeps its chain"
        );
        assert_eq!(
            ledger_status(&test_anyhow!("count validation failed")),
            "failed"
        );
    }

    /// `rivet load` and `rivet compact` cannot collide in the ledger under one run id.
    #[test]
    fn a_load_and_a_compact_of_one_table_under_one_run_id_are_two_ledger_rows() {
        let load = ledger_load_id("run-7", "load", "orders");
        let compact = ledger_load_id("run-7", "compact", "orders");
        assert_ne!(
            load, compact,
            "one key for both means the second command silently replaces the first's \
             audit row"
        );
        assert!(
            load.starts_with("run-7:") && compact.starts_with("run-7:"),
            "the run id must stay the PREFIX — the gate scopes with LIKE '<run-id>%': \
             {load} / {compact}"
        );
        assert_ne!(
            ledger_load_id("run-7", "load", "orders"),
            ledger_load_id("run-7", "load", "invoices")
        );
    }

    /// A load that failed after a leg landed is `failed`, never `refused`.
    #[test]
    fn a_stop_after_a_leg_landed_is_recorded_as_a_failure_not_a_refusal() {
        let stop = load::refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            "refusing to append".into(),
        );

        assert_eq!(
            closing_status(&stop, &[]),
            "refused",
            "nothing landed: the stop is a stop, and the table stays foreign"
        );
        assert_eq!(
            closing_status(&stop, &["run-a".to_string()]),
            "failed",
            "a leg landed, so the warehouse was written"
        );
        let boom = test_anyhow!("count validation failed");
        assert_eq!(closing_status(&boom, &[]), "failed");
        assert_eq!(closing_status(&boom, &["run-a".to_string()]), "failed");
    }

    /// While a table's loads name no server, a load on any server holds the lease of them all.
    #[test]
    fn loads_that_name_no_server_are_leased_to_one_server_at_a_time() {
        let state = StateStore::open_in_memory().unwrap();
        let table = "db.unnamed_lease";
        let on = |server: &str| crate::state::TargetTable::new(server, table);
        let busy = |server: &str| take_table_lease(&state, &on(server), table).is_err();
        let held = take_table_lease(&state, &on("ch-a"), table).unwrap();
        assert_eq!((busy("ch-a"), busy("ch-b")), (true, false));
        drop(held);
        ctx_for(&state, "L1", table).record_success(&["r1".into()], 1);
        let held = take_table_lease(&state, &on("ch-a"), table).unwrap();
        assert_eq!((busy("ch-a"), busy("ch-b")), (true, true));
        drop(held);
        let mut named = ctx_for(&state, "L2", table);
        named.target = on("ch-a");
        named.record_success(&["r1".into()], 1);
        let _held = take_table_lease(&state, &on("ch-a"), table).unwrap();
        assert!(!busy("ch-b"), "every row names its server now");
    }

    /// Two spellings the warehouse files as one table have one history and one lease; where it tells them apart, two.
    #[test]
    fn two_spellings_of_one_table_share_its_history_and_its_lease() {
        use crate::load::TargetLoader as _;
        use crate::load::ledger::target_of;
        let state = StateStore::open_in_memory().unwrap();
        ctx_for(&state, "L1", "db.ORDERS").record_success(&["r1".into()], 1);
        let on = |server: &str| crate::load_tests::fake_loader(1).at(server);
        let folds = |server: &str| on(server).speaking(&crate::snowflake::Snowflake);
        let named = |loader: &crate::load_tests::FakeLoader, table: &str| {
            target_of(loader, &state, table).unwrap().table
        };
        assert_eq!(named(&folds("a"), "orders"), "db.ORDERS");
        assert_eq!(named(&folds("a"), "ORDERS"), "db.ORDERS");
        assert_eq!(named(&folds("a"), "other"), "db.other", "no history");
        assert_eq!(named(&on("a"), "orders"), "db.orders", "told apart by case");
        let lost = StateStore::open_in_memory().unwrap();
        lost.exec_for_test("DROP TABLE load_run");
        let unread = target_of(&folds("a"), &lost, "orders").unwrap_err();
        assert!(unread.is::<load::Refused>(), "{unread:#}");

        let mut elsewhere = ctx_for(&state, "L2", "db.Parts");
        elsewhere.target = crate::state::TargetTable::new("b", "db.Parts");
        elsewhere.record_success(&["r1".into()], 1);
        assert_eq!(named(&folds("a"), "parts"), "db.parts", "another account");
        assert_eq!(named(&folds("b"), "parts"), "db.Parts");
        ctx_for(&state, "L3", "db.Cut").record_writing().unwrap();
        assert_eq!(named(&folds("a"), "cut"), "db.cut", "nothing landed");
        for (id, table) in [("L4", "db.BOTH"), ("L5", "db.both")] {
            ctx_for(&state, id, table).record_success(&["r1".into()], 1);
        }
        assert_eq!(named(&folds("a"), "both"), "db.both", "its own history");

        let lease = |loader: &crate::load_tests::FakeLoader, table: &str| {
            let filed = loader.warehouse().table_identity(table);
            take_table_lease(&state, &table.into(), &filed)
        };
        let held = lease(&folds("a"), "db.Lines").unwrap();
        assert!(lease(&folds("a"), "db.lines").is_err(), "one table");
        assert!(lease(&on("a"), "db.lines").is_ok(), "two tables");
        drop(held);
        assert!(lease(&folds("a"), "db.lines").is_ok());
    }

    /// The load that takes the table's lease records as failed the ones a dead process left open, and no other table's.
    #[test]
    fn a_load_closes_what_a_dead_one_left_open() {
        let state = StateStore::open_in_memory().unwrap();
        for (id, table) in [("L1", "db.dead"), ("L2", "db.alive")] {
            ctx_for(&state, id, table).record_writing().unwrap();
        }
        drop(take_table_lease(&state, &"db.dead".into(), "db.dead").unwrap());
        let status = |table: &str| {
            let rows = state.loads().recent_loads_of(&table.into(), 5).unwrap();
            rows.into_iter().map(|r| r.status).collect::<Vec<_>>()
        };
        assert_eq!(status("db.dead"), ["failed"]);
        assert_eq!(status("db.alive"), ["writing"]);
        assert!(
            state
                .loads()
                .has_unfinished_load(&"db.dead".into())
                .unwrap()
        );
    }

    /// A `LoadCtx` over an arbitrary target — the sibling helper in the other test module is pinned to one table, and the ownership question is per-table.
    fn ctx_for<'a>(state: &'a StateStore, load_id: &'a str, target: &'a str) -> LoadCtx<'a> {
        LoadCtx {
            state,
            load_id,
            export_name: "orders",
            target: target.into(),
            warehouse: "bigquery",
            mode: LoadMode::Cdc,
            source_prefix: "gs://b/exports/orders/",
            source_ident: String::new(),
            active_at_fetch: Some(Default::default()),
            marker_active: Default::default(),
        }
    }

    /// A load whose crash marker the ledger cannot take stops before the write.
    #[test]
    fn an_unrecordable_writing_marker_stops_the_load_before_the_write() {
        let state = StateStore::open_in_memory().unwrap();
        let ctx = ctx_for(&state, "load-cut", "p.d.orders");
        state.exec_for_test("DROP TABLE load_run");
        assert!(
            ctx.record_writing().is_err(),
            "a marker the ledger could not take must stop the load"
        );
    }

    /// A crash marker is on the record but owns nothing; the first success makes the table rivet's own.
    #[test]
    fn a_crash_before_the_first_success_leaves_the_table_unowned() {
        let state = StateStore::open_in_memory().unwrap();
        let target = "p.d.orders";
        let ctx = ctx_for(&state, "load-crash", target);

        ctx.record_writing().unwrap();
        assert!(
            !state.loads().has_landed_load(&target.into()).unwrap(),
            "a load that never completed consumed no run and owns nothing"
        );
        assert_eq!(
            state.loads().recent_loads(Some(target), 10).unwrap()[0].status,
            "writing",
            "the crash is on the record"
        );

        ctx.record(&["r1".to_string()], 7, "success");
        let loads = state.loads().recent_loads(Some(target), 10).unwrap();
        assert_eq!(loads.len(), 1, "the marker was replaced");
        assert_eq!(loads[0].status, "success");
        assert!(state.loads().has_landed_load(&target.into()).unwrap());
    }

    /// A load that wrote its table from a run still writing makes the table rivet's own and leaves the run to be read again; one that wrote nothing owns nothing.
    #[test]
    fn a_first_load_beside_an_ending_run_owns_its_table() {
        let state = StateStore::open_in_memory().unwrap();
        let target = "p.d.orders";
        let mut ctx = ctx_for(&state, "load-early", target);
        ctx.active_at_fetch = Some(["r1".to_string()].into());

        ctx.record_empty_runs(&["r1".to_string()]);
        assert!(!state.loads().has_landed_load(&target.into()).unwrap());

        assert_eq!(ctx.record_success(&["r1".to_string()], 0), ["r1"]);
        assert!(state.loads().has_landed_load(&target.into()).unwrap());
        assert!(!state.loads().is_loaded("r1").unwrap());
    }

    /// Neither a refused nor a failed first load makes a foreign table rivet's own; a success does.
    #[test]
    fn a_refused_load_does_not_make_a_foreign_table_rivets_own() {
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(&dir);
        let prefix = "gs://b/base";
        write_at(&dir, "base/part-0.parquet", b"x");
        let m = success_manifest("run-1", "part-0.parquet");
        write_at(
            &dir,
            "base/manifest-run-1.json",
            &serde_json::to_vec(&m).unwrap(),
        );
        let state = StateStore::open_in_memory().unwrap();
        let plan = plan_at(LoadMode::Full, prefix);
        let target = "p.d.orders";
        let ownership = |state: &StateStore| {
            prepare_load(
                &store,
                &plan,
                state,
                &target.into(),
                false,
                &crate::load::result::JobJournal::default(),
            )
            .unwrap()
            .expect("the run is unloaded")
            .ownership
        };
        assert_eq!(ownership(&state), load::Ownership::Foreign);

        let ctx = LoadCtx {
            state: &state,
            load_id: "load-1",
            export_name: "orders",
            target: target.into(),
            warehouse: "bigquery",
            mode: LoadMode::Full,
            source_prefix: prefix,
            source_ident: String::new(),
            active_at_fetch: Some(Default::default()),
            marker_active: Default::default(),
        };
        let stop = load::refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            "refusing to overwrite".into(),
        );
        ctx.record(&["run-1".to_string()], 0, ledger_status(&stop));
        assert_eq!(
            ownership(&state),
            load::Ownership::Foreign,
            "the second cycle refuses again"
        );
        assert_eq!(
            state.loads().recent_loads(Some(target), 10).unwrap()[0].status,
            "refused",
            "and the stop is on the record"
        );

        ctx.record_failed(&["run-1".to_string()]);
        assert_eq!(
            ownership(&state),
            load::Ownership::Unfinished,
            "a first load that failed owns nothing, so a table that appeared since is refused"
        );

        ctx.record(&["run-1".to_string()], 1, "success");
        assert_eq!(ownership(&state), load::Ownership::Own);
    }

    /// The BUCKET's liveness markers keep a still-writing run out of the consumed set when the LEDGER answers empty without erroring.
    #[test]
    fn a_run_the_bucket_says_is_live_is_not_consumed_when_the_ledger_answers_empty() {
        let state = StateStore::open_in_memory().unwrap();
        let target = "p.d.orders";
        let ctx = LoadCtx {
            state: &state,
            load_id: "load-marker",
            export_name: "orders",
            target: target.into(),
            warehouse: "bigquery",
            mode: LoadMode::Cdc,
            source_prefix: "gs://b/exports/orders/",
            source_ident: String::new(),
            active_at_fetch: Some(Default::default()),
            marker_active: ["run-live".to_string()].into_iter().collect(),
        };
        ctx.record(
            &["run-done".to_string(), "run-live".to_string()],
            2,
            "success",
        );

        let loaded = state.loads().loaded_source_run_ids(&target.into()).unwrap();
        assert!(
            loaded.contains("run-done"),
            "a terminal run must still be recorded, or every load re-reads it: {loaded:?}"
        );
        assert!(
            !loaded.contains("run-live"),
            "the bucket says `run-live` is still writing — recording it consumed strands \
             every part it flushes after this load: {loaded:?}"
        );
    }

    /// The identity guard reads the SAME population the recorder writes.
    #[test]
    fn an_idle_drain_leaves_nothing_to_buffer() {
        assert_eq!(orchestrate::buffer_uris(Vec::new()), None);
        assert_eq!(
            orchestrate::buffer_uris(vec!["gs://b/p/a.parquet".to_string()]),
            Some(vec!["gs://b/p/a.parquet".to_string()])
        );
    }

    /// A stream named `users` over table `t` writes `export_name = t` under family `users`.
    #[test]
    fn a_stream_drain_is_never_taken_for_a_baseline_leg() {
        let mut drain = success_manifest("r1", "cdc-000.parquet");
        drain.export_name = "t".into();
        drain.export_family = "users".into();
        assert!(
            !orchestrate::is_baseline_leg(&drain),
            "mode: cdc is the stream"
        );
        let mut leg = drain.clone();
        leg.mode = "batch".into();
        assert!(
            orchestrate::is_baseline_leg(&leg),
            "a batch run under the prefix is a leg"
        );
    }

    #[test]
    fn only_the_runs_older_than_the_pin_are_compared() {
        let runs: Vec<(String, String)> = ["r3", "r2", "r1"]
            .iter()
            .map(|r| (String::new(), r.to_string()))
            .collect();
        let ids = |v: &[(String, String)]| v.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>();
        assert_eq!(ids(runs_older_than(&runs, "r2")), ["r1"]);
        assert_eq!(ids(runs_older_than(&runs, "r3")), ["r2", "r1"]);
        assert!(runs_older_than(&runs, "r1").is_empty());
        assert!(runs_older_than(&runs, "gone").is_empty());
    }

    #[test]
    fn an_empty_prefix_is_a_typo_warning_only_when_nothing_was_ever_loaded_from_it() {
        assert!(
            orchestrate::empty_prefix_note("t", "gs://b/p/", true, false)
                .is_some_and(|n| n.contains("check the prefix for typos"))
        );
        assert_eq!(
            orchestrate::empty_prefix_note("t", "gs://b/p/", true, true),
            None,
            "loaded then cleaned by cleanup_source is not a typo"
        );
        assert_eq!(
            orchestrate::empty_prefix_note("t", "gs://b/p/", false, false),
            None
        );
    }

    #[test]
    fn an_empty_newest_run_empties_a_full_load_and_is_a_no_op_for_an_append() {
        assert!(
            !orchestrate::nothing_to_load(true, true),
            "the table is now empty"
        );
        assert!(orchestrate::nothing_to_load(false, true));
        assert!(!orchestrate::nothing_to_load(false, false));
        assert!(!orchestrate::nothing_to_load(true, false));
    }

    #[test]
    fn only_unloaded_runs_of_an_append_load_are_compared_with_the_pin() {
        use load::plan::LoadMode;
        let runs: Vec<(String, String)> = ["r3", "r2", "r1"]
            .iter()
            .map(|r| (String::new(), r.to_string()))
            .collect();
        let loaded: std::collections::HashSet<String> = ["r1".to_string()].into();
        assert_eq!(
            runs_loaded_with_the_pin("load", LoadMode::Incremental, &runs, "r3", &loaded),
            ["r2"],
            "r1 already landed: its spelling cannot load NULL any more"
        );
        assert_eq!(
            runs_loaded_with_the_pin("load", LoadMode::Cdc, &runs, "r3", &Default::default()),
            ["r2", "r1"]
        );
        assert!(
            runs_loaded_with_the_pin("load", LoadMode::Full, &runs, "r3", &Default::default())
                .is_empty(),
            "a full load reads only the newest run"
        );
        assert!(
            runs_loaded_with_the_pin("compact", LoadMode::Cdc, &runs, "r3", &Default::default())
                .is_empty(),
            "compact merges the landed buffer and reads no pending run"
        );
    }

    #[test]
    fn the_respelling_refusal_names_each_run_and_both_spellings() {
        assert_eq!(respelled_refusal("orders", "r2", &[]), None);
        let msg = respelled_refusal(
            "orders",
            "r2",
            &[("r1".into(), "\u{441}ity".into(), "city".into())],
        )
        .expect("a respelled run is refused");
        assert!(
            msg.starts_with("load [orders]: run r1 wrote `\u{441}ity` where run r2 writes `city`."),
            "{msg}"
        );
        assert!(msg.contains("Nothing was loaded"), "{msg}");
    }

    /// The stops the load glue raises name their codes.
    #[test]
    fn each_load_glue_stop_carries_its_code() {
        let code = |e: anyhow::Error| {
            (
                crate::error::error_code(&e),
                crate::error::classify_exit(&e),
            )
        };
        let respelled = [("r1".into(), "\u{441}ity".into(), "city".into())];
        assert_eq!(
            code(respelled_stop("orders", "r2", &respelled).unwrap_err()),
            (Some("RIVET_LOAD_COLUMN_RESPELLED"), 5)
        );
        assert!(respelled_stop("orders", "r2", &[]).is_ok());
        let pinned = success_manifest("r2", "p2.parquet");
        let mut late = success_manifest("r3", "p3.parquet");
        late.finished_at = "2026-08-21T00:01:00.250Z".into();
        let pin = ("r2".to_string(), "2026-08-21T00:01:00Z".to_string());
        let runs: Vec<_> = [pinned, late]
            .into_iter()
            .map(|m| (m.run_id.clone(), m))
            .collect();
        assert_eq!(
            code(late_runs_stop("orders", &runs, Some(&pin)).unwrap_err()).0,
            Some("RIVET_LOAD_RUN_LANDED_DURING_LOAD")
        );
        for (e, want) in [
            (
                rebaseline_stop("p.d.t", &crate::bigquery::BigQuery),
                "RIVET_LOAD_REBASELINE_OVER_CHANGES",
            ),
            (
                snapshot_over_full_table_stop("p.d.t", &crate::bigquery::BigQuery),
                "RIVET_LOAD_TARGET_OBJECT_CONFLICT",
            ),
        ] {
            assert!(e.is::<load::Refused>(), "{want}");
            assert_eq!(ledger_status(&e), "refused");
            assert_eq!(code(e), (Some(want), 5));
        }
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let key = format!("p.d.busy_{}", std::process::id());
        let _held = take_table_lease(&state, &key.as_str().into(), &key).unwrap();
        let Err(busy) = take_table_lease(&state, &key.as_str().into(), &key) else {
            panic!("a held table refuses a second taker");
        };
        assert_eq!(code(busy), (Some("RIVET_LOAD_TABLE_BUSY"), 2));
        let mut keyless = crate::load_tests::test_plan(LoadMode::Cdc, "gs://b/p/");
        keyless.pk.clear();
        assert_eq!(
            code(require_pk(&keyless, "cdc").unwrap_err()),
            (Some("RIVET_LOAD_PRIMARY_KEY_MISSING"), 1)
        );
        assert_eq!(
            code(no_outcome_error("load", "t")),
            (Some("RIVET_INTERNAL_LOAD_INVARIANT"), 6)
        );
    }

    #[test]
    fn the_pin_names_the_newer_runs_it_passed_over_and_stays_quiet_otherwise() {
        assert_eq!(skipped_runs_note("orders", "r1", &[]), None);
        let note = skipped_runs_note("orders", "r1", &["r3", "r2"]).expect("named");
        assert!(note.contains("orders") && note.contains("r1"), "{note}");
        assert!(
            note.contains("2 newer run(s)") && note.contains("r3, r2"),
            "{note}"
        );
    }

    /// An unreadable ledger cannot vouch that no other source loaded the table: refuse, never skip the check.
    #[test]
    fn an_unreadable_source_identity_ledger_refuses_the_load() {
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(&dir);
        let prefix = "gs://b/base";
        write_at(&dir, "base/part-1.parquet", b"x");
        let good = success_manifest("run-1", "part-1.parquet");
        write_at(
            &dir,
            "base/manifest-run-1.json",
            &serde_json::to_vec(&good).unwrap(),
        );
        let state = StateStore::open_in_memory().unwrap();
        state.exec_for_test("DROP TABLE loaded_source_run");
        let plan = plan_at(LoadMode::Full, prefix);
        let err = prepare_load(
            &store,
            &plan,
            &state,
            &"p.d.orders".into(),
            false,
            &crate::load::result::JobJournal::default(),
        )
        .err()
        .expect("an unreadable ledger must refuse, not skip the cross-source check");
        assert!(
            format!("{err:#}").contains("could not say which source last loaded"),
            "{err:#}"
        );
    }

    /// The "not one is Success" note is for a prefix that holds manifests and no Success run.
    #[test]
    fn the_no_success_note_is_for_manifests_without_one_success() {
        let note = |seen, ok| no_success_note("orders", "gs://b/p", seen, ok, false);
        let said = note(3, 0).expect("three aborted runs");
        assert!(said.contains(
            "3 manifest(s) under gs://b/p and NOT ONE is Success — every run there was stopped, aborted, \
             failed `--reconcile` or is still writing, so nothing has been loaded."
        ));
        assert!(said.starts_with("  load [orders]:"));
        assert!(note(1, 0).is_some());
        assert_eq!(note(0, 0), None, "an empty prefix has its own note");
        assert_eq!(
            note(3, 1),
            None,
            "one Success run: the selection is up to date"
        );
        assert_eq!(note(1, 1), None);
    }

    /// An append load whose ledger cannot say which runs are loaded is refused for that reason, before anything else is asked of the ledger.
    #[test]
    fn an_append_load_is_refused_for_the_unreadable_loaded_set_itself() {
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(&dir);
        let prefix = "gs://b/base";
        write_at(&dir, "base/part-1.parquet", b"x");
        let good = success_manifest("run-1", "part-1.parquet");
        write_at(
            &dir,
            "base/manifest-run-1.json",
            &serde_json::to_vec(&good).unwrap(),
        );
        let state = StateStore::open_in_memory().unwrap();
        state.exec_for_test("DROP TABLE loaded_source_run");
        let said = |mode| {
            let err = prepare_load(
                &store,
                &plan_at(mode, prefix),
                &state,
                &"p.d.orders".into(),
                false,
                &crate::load::result::JobJournal::default(),
            )
            .err()
            .expect("an unreadable ledger refuses the load");
            format!("{err:#}")
        };
        for mode in [LoadMode::Incremental, LoadMode::Cdc] {
            let said = said(mode);
            assert!(
                said.contains("cannot read which extraction runs are already loaded")
                    && said.contains("refusing an append load"),
                "{mode:?}: {said}"
            );
        }
        assert!(
            !said(LoadMode::Full).contains("refusing an append load"),
            "a full load overwrites and does not consult the loaded set"
        );
    }

    #[test]
    fn a_running_marker_does_not_impersonate_the_source_identity() {
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(&dir);
        let prefix = "gs://b/base";
        write_at(&dir, "base/part-1.parquet", b"x");
        let good = success_manifest("run-1", "part-1.parquet");
        write_at(
            &dir,
            "base/manifest-run-1.json",
            &serde_json::to_vec(&good).unwrap(),
        );
        let mut marker = success_manifest("run-0", "part-0.parquet");
        marker.status = crate::manifest::ManifestStatus::Running;
        marker.source.schema = None;
        marker.source.table = None;
        marker.parts.clear();
        marker.part_count = 0;
        marker.row_count = 0;
        write_at(
            &dir,
            "base/manifest-run-0.json",
            &serde_json::to_vec(&marker).unwrap(),
        );

        let state = StateStore::open_in_memory().unwrap();
        let target = "p.d.orders";
        LoadCtx {
            state: &state,
            load_id: "load-0",
            export_name: "orders",
            target: target.into(),
            warehouse: "bigquery",
            mode: LoadMode::Cdc,
            source_prefix: prefix,
            source_ident: crate::manifest::identity_source(&good),
            active_at_fetch: Some(Default::default()),
            marker_active: Default::default(),
        }
        .record(&["run-9".to_string()], 1, "success");

        let plan = plan_at(LoadMode::Cdc, prefix);
        let prepared = prepare_load(
            &store,
            &plan,
            &state,
            &target.into(),
            false,
            &crate::load::result::JobJournal::default(),
        )
        .expect("a live run's marker is not another source");
        assert!(prepared.is_some(), "run-1 is unloaded and must be selected");
    }

    /// A resolved plan, so a test can vary the ONE field it is about.
    fn plan_at(mode: LoadMode, gcs_prefix: &str) -> LoadPlan {
        crate::load_tests::test_plan(mode, gcs_prefix)
    }

    /// An fs-backed store over `dir`, standing in for the bucket.
    fn fs_store(dir: &tempfile::TempDir) -> GcsStore {
        GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap()
    }

    pub(super) fn write_at(dir: &tempfile::TempDir, rel: &str, bytes: &[u8]) {
        let p = dir.path().join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, bytes).unwrap();
    }

    /// An incremental run's manifest: `cursor_low` is the value it resumed from, `None` on a whole-table pass.
    fn incremental_manifest(
        run: &str,
        started_at: &str,
        cursor_low: Option<&str>,
    ) -> (String, crate::manifest::RunManifest) {
        let mut m = success_manifest(run, "part.parquet");
        m.mode = "incremental".into();
        m.started_at = started_at.into();
        m.source.extraction = Some(
            serde_json::from_value(serde_json::json!({
                "strategy": "incremental",
                "cursor_column": "id",
                "cursor_low": cursor_low,
                "cursor_high": "9",
            }))
            .unwrap(),
        );
        (format!("base/{run}/manifest.json"), m)
    }

    fn ids(runs: &[(String, crate::manifest::RunManifest)]) -> Vec<String> {
        runs.iter().map(|(_, m)| m.run_id.clone()).collect()
    }

    /// Write each run's manifest under `base/<run>/`, and its one part unless the run is in `lost`.
    fn stage_runs(
        dir: &tempfile::TempDir,
        runs: &[(String, crate::manifest::RunManifest)],
        lost: &[&str],
    ) {
        for (key, m) in runs {
            write_at(dir, key, &serde_json::to_vec(m).unwrap());
            if !lost.contains(&m.run_id.as_str()) {
                write_at(dir, &format!("base/{}/part.parquet", m.run_id), b"x");
            }
        }
    }

    /// A baseline leg of a stream, or one of its drains.
    fn stream_manifest(run: &str, mode: &str, at: &str) -> (String, crate::manifest::RunManifest) {
        let mut m = success_manifest(run, "part.parquet");
        m.mode = mode.into();
        m.started_at = at.into();
        m.finished_at = at.into();
        (format!("base/{run}/manifest.json"), m)
    }

    /// A run a newer whole-table run supersedes is never read, so its lost part stops no load; a lost part of a run the load reads does.
    #[test]
    fn a_superseded_runs_lost_part_stops_no_load() {
        use crate::load::plan::CdcLayout::{BaseAndBuffer, LogAndView};
        let prefix = "gs://b/base";
        let incremental = vec![
            incremental_manifest("old", "2026-09-01T00:00:00Z", Some("5")),
            incremental_manifest("whole", "2026-09-02T00:00:00Z", None),
            incremental_manifest("delta", "2026-09-03T00:00:00Z", Some("9")),
        ];
        let stream = vec![
            stream_manifest("old", "full", "2026-09-01T00:00:00Z"),
            stream_manifest("whole", "full", "2026-09-02T00:00:00Z"),
            stream_manifest("delta", "cdc", "2026-09-03T00:00:00Z"),
        ];
        let prepared = |mode, layout, runs: &[_], lost: &str| {
            let dir = tempfile::tempdir().unwrap();
            stage_runs(&dir, runs, &[lost]);
            let mut plan = plan_at(mode, prefix);
            plan.layout = layout;
            prepare_load(
                &fs_store(&dir),
                &plan,
                &StateStore::open_in_memory().unwrap(),
                &"p.d.orders".into(),
                false,
                &crate::load::result::JobJournal::default(),
            )
            .map(|inputs| inputs.expect("unloaded runs").uris)
        };
        let kept = ["delta", "whole"].map(|r| format!("gs://b/base/{r}/part.parquet"));
        for (mode, layout, runs) in [
            (LoadMode::Incremental, LogAndView, &incremental),
            (LoadMode::Incremental, BaseAndBuffer, &incremental),
            (LoadMode::Cdc, BaseAndBuffer, &stream),
        ] {
            assert_eq!(prepared(mode, layout, runs, "old").unwrap(), kept);
            for read in ["whole", "delta"] {
                let e = prepared(mode, layout, runs, read).unwrap_err();
                crate::error::assert_coded(&e, "RIVET_LOAD_RUN_NOT_LOADABLE", 5);
            }
        }
        let e = prepared(LoadMode::Cdc, LogAndView, &stream, "old").unwrap_err();
        crate::error::assert_coded(&e, "RIVET_LOAD_RUN_NOT_LOADABLE", 5);
        assert_eq!(
            prepared(LoadMode::Full, LogAndView, &stream[..2], "old").unwrap(),
            kept[1..]
        );
    }

    #[test]
    fn the_latest_whole_table_run_lands_first_and_only_later_deltas_follow() {
        let split: SplitRuns = split_runs(
            &[
                incremental_manifest("d0", "2026-09-01T00:00:00Z", Some("5")),
                incremental_manifest("f1", "2026-09-02T00:00:00Z", None),
                incremental_manifest("d3", "2026-09-04T00:00:00Z", Some("9")),
                incremental_manifest("d2", "2026-09-03T00:00:00Z", Some("7")),
            ],
            load::plan::CdcLayout::LogAndView,
        );
        assert_eq!(
            split.first_pass.map(|(_, m)| m.run_id).as_deref(),
            Some("f1")
        );
        assert_eq!(ids(&split.deltas), ["d2", "d3"], "deltas in start order");
        assert_eq!(split.superseded, ["d0"]);
    }

    #[test]
    fn two_whole_table_runs_keep_only_the_latest() {
        let split = split_runs(
            &[
                incremental_manifest("f1", "2026-09-01T00:00:00Z", None),
                incremental_manifest("d2", "2026-09-02T00:00:00Z", Some("3")),
                incremental_manifest("f3", "2026-09-03T00:00:00Z", None),
            ],
            load::plan::CdcLayout::LogAndView,
        );
        assert_eq!(
            split.first_pass.map(|(_, m)| m.run_id).as_deref(),
            Some("f3")
        );
        assert!(split.deltas.is_empty());
        assert_eq!(split.superseded, ["f1", "d2"]);
    }

    #[test]
    fn a_run_that_may_reread_rows_starts_an_append_of_its_own() {
        let day = |d: u8| format!("2026-09-0{d}T00:00:00Z");
        let mut unsaid = incremental_manifest("k3", &day(3), Some("5"));
        let read = unsaid.1.source.extraction.as_mut().expect("an extraction");
        read.cursor_column = None;
        let keyset = |id: &str, d: u8, from_first_key: bool| {
            let mut run = unsaid.clone();
            run.1 = incremental_manifest(id, &day(d), Some("5")).1;
            let read = run.1.source.extraction.as_mut().expect("an extraction");
            read.cursor_column = None;
            read.from_first_key = Some(from_first_key);
            run
        };
        let (past, first) = (keyset("k6", 6, false), keyset("k7", 7, true));
        let runs = [
            incremental_manifest("d1", &day(1), Some("1")),
            incremental_manifest("d2", &day(2), Some("3")),
            unsaid,
            incremental_manifest("d4", &day(4), Some("7")),
            incremental_manifest("w5", &day(5), None),
            past,
            first,
        ];
        let cuts: Vec<_> = runs_by_pass(&runs)
            .map(|(runs, rereads)| (ids(runs).join(" "), rereads))
            .collect();
        assert_eq!(
            cuts,
            [
                ("d1 d2", false),
                ("k3 d4", true),
                ("w5 k6", true),
                ("k7", true)
            ]
            .map(|(runs, rereads)| (runs.to_string(), rereads))
        );
    }

    #[test]
    fn passes_land_in_order_and_each_reread_outranks_what_landed_before() {
        let fake = crate::load_tests::fake_loader(3);
        let pass = |uri: &str, rereads: bool| LogPass {
            uris: vec![uri.to_string()],
            rows: 3,
            rereads,
        };
        let passes = [pass("a", false), pass("b", true), pass("c", true)];
        let (specs, pk) = (Vec::new(), ["id".to_string()]);
        let whole = load::Append {
            loader: &fake,
            table: "t",
            specs: &specs,
            uris: &[],
            pk: &pk,
            expected_delta: None,
            ownership: load::Ownership::Foreign,
            outranks_held: false,
            renames: &Default::default(),
        };
        let seen = std::cell::RefCell::new(Vec::new());
        let asked_as = std::cell::RefCell::new(Vec::new());
        let landed = append_passes(whole, &passes, |a| {
            let asked = (a.uris[0].clone(), a.outranks_held, a.expected_delta);
            seen.borrow_mut().push(asked);
            asked_as.borrow_mut().push(a.ownership);
            Ok(load::CdcLoadReport {
                rows_appended: 3,
                changes_table: "t__changes".into(),
                target: "t".into(),
                target_kind: load::ChangelogTarget::View,
                source_cleaned: false,
                baseline: None,
            })
        })
        .unwrap();
        assert_eq!(landed.rows_appended, 9);
        use load::Ownership::{Foreign, Own};
        assert_eq!(asked_as.into_inner(), [Foreign, Own, Own]);
        let want = [("a", false), ("b", true), ("c", true)];
        assert_eq!(
            seen.into_inner(),
            want.map(|(uri, outranks)| (uri.to_string(), outranks, Some(3)))
        );
    }

    #[test]
    fn deltas_and_manifests_without_cursor_data_never_land_as_a_table() {
        let mut legacy = success_manifest("old", "part.parquet");
        legacy.started_at = "2026-08-01T00:00:00Z".into();
        let split = split_runs(
            &[
                incremental_manifest("d2", "2026-09-02T00:00:00Z", Some("3")),
                ("base/old/manifest.json".to_string(), legacy),
                incremental_manifest("d1", "2026-09-01T00:00:00Z", Some("1")),
            ],
            load::plan::CdcLayout::LogAndView,
        );
        assert!(split.first_pass.is_none());
        assert_eq!(ids(&split.deltas), ["old", "d1", "d2"]);
        assert!(split.superseded.is_empty());
    }

    #[test]
    fn a_landed_leg_leaves_only_the_rest_for_the_closing_record() {
        let all = ids(&[
            incremental_manifest("f1", "2026-09-01T00:00:00Z", None),
            incremental_manifest("d2", "2026-09-02T00:00:00Z", Some("3")),
            incremental_manifest("d3", "2026-09-03T00:00:00Z", Some("5")),
        ]);
        assert_eq!(remaining_run_ids(&all, &["f1".to_string()]), ["d2", "d3"]);
        assert_eq!(remaining_run_ids(&all, &[]), all);
        assert!(remaining_run_ids(&all, &all).is_empty());
        let one = ["f1".to_string()];
        assert!(closing_record_applies(&all, &[]), "one-row load");
        assert!(
            closing_record_applies(&[], &[]),
            "an up-to-date load still records"
        );
        assert!(
            closing_record_applies(&one, &one),
            "deltas after a landed leg"
        );
        assert!(
            !closing_record_applies(&[], &one),
            "the legs covered everything: no empty second row"
        );
    }

    #[test]
    fn has_deltas_reads_the_split() {
        let delta = incremental_manifest("d1", "2026-09-02T00:00:00Z", Some("1"));
        let first = incremental_manifest("f1", "2026-09-01T00:00:00Z", None);
        assert!(
            split_runs(
                std::slice::from_ref(&delta),
                load::plan::CdcLayout::LogAndView
            )
            .has_deltas()
        );
        assert!(
            !split_runs(
                std::slice::from_ref(&first),
                load::plan::CdcLayout::LogAndView
            )
            .has_deltas()
        );
        assert!(split_runs(&[first, delta], load::plan::CdcLayout::LogAndView).has_deltas());
    }

    /// A whole-table run is landed as `<table>` ONLY when that name is free.
    #[test]
    fn a_whole_table_run_joins_the_log_whenever_the_target_already_exists() {
        use load::ObjectKind::*;
        for base_and_buffer in [false, true] {
            assert!(whole_table_run_joins_the_log(base_and_buffer, View, Absent));
            assert!(whole_table_run_joins_the_log(
                base_and_buffer,
                Table,
                Absent
            ));
            assert!(!whole_table_run_joins_the_log(
                base_and_buffer,
                Absent,
                Absent
            ));
            assert!(!whole_table_run_joins_the_log(
                base_and_buffer,
                Other,
                Table
            ));
        }
        assert!(whole_table_run_joins_the_log(false, Absent, Table));
        assert_eq!(
            whole_pass_into_buffer_note("p.d.orders", "f1"),
            "  note: `p.d.orders` already holds the base, and run f1 re-read the whole table — it \
             is appended to the buffer `p.d.orders__changes` for `rivet compact` to merge by key, \
             never replacing the base: a row the pass no longer holds stays in it"
        );
        assert!(!whole_table_run_joins_the_log(true, Absent, Table));

        let on_table = whole_table_run_note(Table, "p.d.orders", "f1");
        assert!(
            on_table.contains("never overwrites a table that exists"),
            "{on_table}"
        );
        assert!(on_table.contains("p.d.orders__changes"), "{on_table}");
        let on_view = whole_table_run_note(View, "p.d.orders", "f1");
        assert!(on_view.contains("instead of replacing it"), "{on_view}");

        let first = incremental_manifest("f1", "2026-09-02T00:00:00Z", None);
        let before = incremental_manifest("d0", "2026-09-01T00:00:00Z", Some("1"));
        let after = incremental_manifest("d2", "2026-09-03T00:00:00Z", Some("9"));
        let mut split = split_runs(
            &[after.clone(), first.clone(), before],
            load::plan::CdcLayout::LogAndView,
        );
        assert_eq!(split.superseded, ["d0"]);
        split.whole_table_run_joins_the_log();
        assert!(split.first_pass.is_none());
        let deltas: Vec<&str> = split
            .deltas
            .iter()
            .map(|(_, m)| m.run_id.as_str())
            .collect();
        assert_eq!(deltas, ["f1", "d2"], "in started-at order");
        assert_eq!(
            split.superseded,
            ["d0"],
            "a run the whole pass covers stays superseded"
        );

        let mut none = split_runs(
            std::slice::from_ref(&after),
            load::plan::CdcLayout::LogAndView,
        );
        none.whole_table_run_joins_the_log();
        assert_eq!(none.deltas.len(), 1, "nothing to demote");
    }

    #[test]
    fn a_snapshot_leg_conflicts_only_with_a_full_load_table() {
        use load::ObjectKind::*;
        assert!(snapshot_over_full_table(true, Table));
        assert!(!snapshot_over_full_table(false, Table));
        assert!(!snapshot_over_full_table(true, View));
        assert!(!snapshot_over_full_table(true, Absent));
    }

    /// A minimal Success manifest whose one part exists in the store.
    #[test]
    fn a_run_that_finished_after_the_pinned_one_is_refused_this_cycle() {
        let mut older = success_manifest("r1", "p1.parquet");
        older.finished_at = "2026-08-21T00:00:30Z".into();
        let pinned = success_manifest("r2", "p2.parquet");
        let mut late = success_manifest("r3", "p3.parquet");
        late.finished_at = "2026-08-21T00:01:00.250Z".into();
        let pin = ("r2".to_string(), "2026-08-21T00:01:00Z".to_string());
        let runs = |ms: Vec<crate::manifest::RunManifest>| {
            ms.into_iter()
                .map(|m| (m.run_id.clone(), m))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            late_runs_refusal(
                "orders",
                &runs(vec![older.clone(), pinned.clone()]),
                Some(&pin)
            ),
            None
        );
        let why =
            late_runs_refusal("orders", &runs(vec![pinned, late]), Some(&pin)).expect("r3 is late");
        assert!(
            why.contains("r3") && why.contains("r2") && why.contains("orders"),
            "{why}"
        );
        assert_eq!(late_runs_refusal("orders", &runs(vec![older]), None), None);
    }

    #[test]
    fn a_newer_run_the_pin_skipped_for_want_of_a_spec_is_not_refused_as_late() {
        let mut r1 = success_manifest("r1", "p1.parquet");
        r1.finished_at = "2026-08-21T00:00:30Z".into();
        let r2 = success_manifest("r2", "p2.parquet");
        let mut r3 = success_manifest("r3", "p3.parquet");
        r3.finished_at = "2026-08-21T00:01:00.250Z".into();
        let newest_first = vec![
            (r2.finished_at.clone(), "r2".to_string()),
            (r1.finished_at.clone(), "r1".to_string()),
        ];
        let pin = crate::load::pin::listing_pin(&newest_first, "r1");
        let keyed = |ms: Vec<crate::manifest::RunManifest>| {
            ms.into_iter()
                .map(|m| (m.run_id.clone(), m))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            late_runs_refusal("orders", &keyed(vec![r1, r2.clone()]), Some(&pin)),
            None,
            "r2 was listed by the pin and loads under r1's columns"
        );
        assert!(late_runs_refusal("orders", &keyed(vec![r2, r3]), Some(&pin)).is_some());
    }

    /// The partition budget measures the files that land in the PARTITIONED target.
    #[test]
    fn the_partition_budget_measures_the_base_leg_only_under_base_and_buffer() {
        let mut baseline = success_manifest("r1", "r1-000.parquet");
        baseline.mode = "chunked".into();
        let stream = success_manifest("r2", "cdc-000.parquet");
        let runs = vec![
            ("base/manifest-r1.json".to_string(), baseline),
            ("base/manifest-r2.json".to_string(), stream.clone()),
        ];
        let uris = vec![
            "gs://b/base/r1-000.parquet".to_string(),
            "gs://b/base/cdc-000.parquet".to_string(),
        ];

        assert_eq!(
            budgeted_uris(CdcLayout::BaseAndBuffer, &runs, &uris),
            vec!["gs://b/base/r1-000.parquet".to_string()],
            "the buffer's file is never partitioned, so it is not budgeted"
        );
        assert_eq!(
            budgeted_uris(CdcLayout::LogAndView, &runs, &uris),
            uris,
            "a changelog IS partitioned like its table — every file is budgeted"
        );
        let stream_only = vec![("base/manifest-r2.json".to_string(), stream)];
        assert!(
            budgeted_uris(CdcLayout::BaseAndBuffer, &stream_only, &uris).is_empty(),
            "a cycle with no baseline leg writes nothing partitioned"
        );
    }

    pub(super) use crate::load_tests::run_manifest as success_manifest;

    /// Round-10: a column the staged parquet records but the live source lost must WARN (Snowflake silently omits it.
    #[test]
    fn a_dropped_source_column_warns_and_an_added_one_does_not() {
        use crate::manifest::ColumnChecksum;
        let mut m = success_manifest("r1", "p.parquet");
        m.column_checksums = Some(vec![
            ColumnChecksum {
                name: "id".into(),
                checksum: "0".into(),
            },
            ColumnChecksum {
                name: "legacy_col".into(),
                checksum: "0".into(),
            },
        ]);
        let notes = spec_manifest_column_drift(&["id".into(), "brand_new".into()], &[m.clone()]);
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert!(notes[0].contains("legacy_col") && notes[0].contains("SILENTLY"));
        m.column_checksums = None;
        assert!(
            spec_manifest_column_drift(&["id".into()], &[m]).is_empty(),
            "checksum-less manifests carry no column names — nothing to compare"
        );
    }

    /// THE ROUND-4 TOCTOU, at the boundary and through the real producer.
    #[test]
    fn a_run_finishing_during_the_copy_is_not_recorded_as_consumed() {
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(&dir);
        let prefix = "gs://b/base";
        for (run, part) in [("run-live", "live-0.parquet"), ("r-done", "done-0.parquet")] {
            write_at(&dir, &format!("base/{part}"), b"x");
            let m = success_manifest(run, part);
            write_at(
                &dir,
                &format!("base/manifest-{run}.json"),
                &serde_json::to_vec(&m).unwrap(),
            );
        }
        let state = state_with_active_run(prefix);
        state
            .runs()
            .begin_run("r-done", "orders", prefix, "2026-08-21T00:00:00Z")
            .unwrap();
        state
            .runs()
            .finish_run("r-done", "success", "2026-08-21T00:01:00Z")
            .unwrap();
        let plan = plan_at(LoadMode::Cdc, prefix);
        let inputs = prepare_load(
            &store,
            &plan,
            &state,
            &"p.d.orders".into(),
            false,
            &crate::load::result::JobJournal::default(),
        )
        .unwrap()
        .expect("two unloaded Success runs must select");
        assert_eq!(
            inputs
                .active_at_fetch
                .as_ref()
                .map(|a| a.contains("run-live")),
            Some(true),
            "the fixture must catch the run mid-write, or this test grades nothing"
        );
        assert_eq!(inputs.source_run_ids.len(), 2);

        state
            .runs()
            .finish_run("run-live", "success", "2026-08-21T00:02:00Z")
            .unwrap();

        let ctx = LoadCtx {
            state: &state,
            load_id: "load-1",
            export_name: "orders",
            target: "proj.ds.orders".into(),
            warehouse: "bigquery",
            mode: LoadMode::Cdc,
            source_prefix: prefix,
            source_ident: inputs.source_ident.clone(),
            active_at_fetch: inputs.active_at_fetch.clone(),
            marker_active: Default::default(),
        };
        ctx.record_success(&inputs.source_run_ids, 2);

        let loaded = state
            .loads()
            .loaded_source_run_ids(&"proj.ds.orders".into())
            .unwrap();
        assert!(
            loaded.contains("r-done"),
            "positive control: the run terminal at FETCH time is consumed, got {loaded:?}"
        );
        assert!(
            !loaded.contains("run-live") && !loaded.contains("r-live"),
            "a run live at fetch time finished during the copy — consuming it strands its \
             post-fetch parts: {loaded:?}"
        );
    }

    /// A state store with `run` recorded `running` on `prefix` — the ledger's "a run is writing here right now".
    fn state_with_active_run(prefix: &str) -> StateStore {
        let s = StateStore::open_in_memory().unwrap();
        s.runs()
            .begin_run("run-live", "orders", prefix, "2026-08-21T00:00:00Z")
            .unwrap();
        s
    }

    /// Only a `mode: cdc` table needs the `__pos` parse engine resolved.
    #[test]
    fn only_a_cdc_plan_needs_the_source_engine() {
        assert!(!needs_source_engine(&[]), "no tables, no engine");
        for batch in [LoadMode::Full, LoadMode::Incremental] {
            assert!(
                !needs_source_engine(&[plan_at(batch, "gs://b/base")]),
                "{batch:?} is a batch mode and must not open the source"
            );
        }
        assert!(needs_source_engine(&[plan_at(
            LoadMode::Cdc,
            "gs://b/base"
        )]));
        assert!(needs_source_engine(&[
            plan_at(LoadMode::Full, "gs://b/base"),
            plan_at(LoadMode::Cdc, "gs://b/base"),
        ]));
    }

    /// ClickHouse cannot adopt the table under CDC, so its refusal offers only the drop.
    #[test]
    fn a_snapshot_over_a_full_table_offers_only_the_ways_out_the_warehouse_takes() {
        let bq = snapshot_over_full_table_refusal("p.d.t", &crate::bigquery::BigQuery);
        assert!(
            bq.contains("drop the table") && bq.contains("without `initial: snapshot`"),
            "{bq}"
        );
        let ch = snapshot_over_full_table_refusal("d.t", &crate::clickhouse::ClickHouse);
        assert!(
            ch.contains("drop the table") && !ch.contains("without `initial"),
            "{ch}"
        );
    }

    /// The ledger's three answers, each decisive.
    #[test]
    fn ledger_says_active_is_conservative_on_error_and_silent_when_absent() {
        assert!(!ledger_says_active(Ok(false)));
        assert!(ledger_says_active(Ok(true)));
        assert!(
            ledger_says_active(Err(test_anyhow!("state db unreachable"))),
            "a ledger the load cannot read must not license a delete"
        );
    }

    /// The two-signal fold as a truth table.
    #[test]
    fn either_activity_signal_alone_spares_the_prefix() {
        assert!(!prefix_is_active(false, false), "nothing is writing here");
        assert!(
            prefix_is_active(true, false),
            "the ledger alone is enough — a foreign bucket may carry no marker"
        );
        assert!(
            prefix_is_active(false, true),
            "the marker alone is enough — another state's run is not in this ledger"
        );
        assert!(prefix_is_active(true, true));
    }

    /// The whole guard over a real (filesystem-backed) store.
    #[test]
    fn prefix_has_active_run_reads_the_ledger_and_fails_safe() {
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(&dir);
        write_at(&dir, "base/part-000000.parquet", b"rows");
        let prefix = "gs://b/base";

        let idle = StateStore::open_in_memory().unwrap();
        assert!(!prefix_has_active_run(&store, prefix, &idle));

        let live = state_with_active_run(prefix);
        assert!(prefix_has_active_run(&store, prefix, &live));

        assert!(
            prefix_has_active_run(&store, "not-a-gs-uri", &idle),
            "an unreadable prefix must count as active: a delete needs proof, not silence"
        );
    }

    /// What cleanup and gc decide for a live run recorded at a base prefix and a per-table child, under path text a LIKE pattern or an escape would misread.
    fn assert_cleanup_and_gc_follow_the_literal_prefix(state: &StateStore, tag: &str) {
        for (i, (seg, twin)) in [
            ("a\\b", "ab"),
            ("p\\q", "pq"),
            ("a_b", "aXb"),
            ("a%b", "aXYb"),
        ]
        .iter()
        .enumerate()
        {
            let base = format!("gs://b/{tag}_{i}/{seg}/");
            let child = format!("gs://b/{tag}_{i}/{seg}/orders");
            let twin_child = format!("gs://b/{tag}_{i}/{twin}/orders");
            let run = format!("{tag}_run_{i}");
            state
                .runs()
                .begin_run(&run, "cdc", &base, "2026-08-21T00:00:00Z")
                .unwrap();
            let dir = tempfile::tempdir().unwrap();
            write_at(
                &dir,
                &format!("{tag}_{i}/{twin}/orders/part-000000.parquet"),
                b"rows",
            );
            assert!(
                prefix_has_active_run(&fs_store(&dir), &child, state),
                "cleanup must refuse the child {child:?} of a live run on {base:?}"
            );
            assert!(
                !prefix_has_active_run(&fs_store(&dir), &twin_child, state),
                "the look-alike {twin_child:?} is not under the live run's {base:?}"
            );
            if !seg.contains('\\') {
                write_at(
                    &dir,
                    &format!("{tag}_{i}/{seg}/orders/part-000000.parquet"),
                    b"rows",
                );
                maybe_gc_orphans(&fs_store(&dir), &plan_at(LoadMode::Full, &child), state);
                assert!(
                    dir.path()
                        .join(format!("{tag}_{i}/{seg}/orders/part-000000.parquet"))
                        .exists(),
                    "gc must spare the unmanifested part under the live run on {base:?}"
                );
                maybe_gc_orphans(
                    &fs_store(&dir),
                    &plan_at(LoadMode::Full, &twin_child),
                    state,
                );
                assert!(
                    !dir.path()
                        .join(format!("{tag}_{i}/{twin}/orders/part-000000.parquet"))
                        .exists(),
                    "gc must collect the look-alike {twin_child:?}: no run is writing under it"
                );
            }
            state
                .runs()
                .finish_run(&run, "success", "2026-08-21T00:00:01Z")
                .unwrap();
        }
    }

    #[test]
    fn sqlite_state_cleanup_and_gc_follow_the_literal_prefix() {
        let s = StateStore::open_in_memory().unwrap();
        assert_cleanup_and_gc_follow_the_literal_prefix(&s, "sq");
    }

    #[test]
    fn postgres_state_cleanup_and_gc_follow_the_literal_prefix() {
        let Some(s) = StateStore::postgres_for_test() else {
            return;
        };
        let tag = format!("pg{}", std::process::id());
        assert_cleanup_and_gc_follow_the_literal_prefix(&s, &tag);
    }

    /// The cleanup truth table, including the LAZINESS the `if` chain had.
    #[test]
    fn cleanup_verdict_refuses_under_a_live_run_and_never_probes_unrequested() {
        assert_eq!(
            cleanup_verdict(false, || panic!(
                "must not probe when cleanup was not requested"
            )),
            CleanupVerdict::NotRequested
        );
        assert_eq!(
            cleanup_verdict(true, || true),
            CleanupVerdict::RefusedRunActive
        );
        assert_eq!(cleanup_verdict(true, || false), CleanupVerdict::Delete);
    }

    /// The wiring: the delete target only materialises when cleanup was asked for AND the prefix is idle.
    #[test]
    fn cleanup_target_is_the_prefix_only_when_asked_and_idle() {
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(&dir);
        let prefix = "gs://b/base";
        let idle = StateStore::open_in_memory().unwrap();

        let mut plan = plan_at(LoadMode::Full, prefix);
        assert!(
            cleanup_target(&plan, &store, &idle).is_none(),
            "cleanup_source is off — nothing may be deleted"
        );

        plan.load.cleanup_source = true;
        assert_eq!(
            cleanup_target(&plan, &store, &idle).map(|(_, p)| p),
            Some(prefix),
            "asked for, and idle: the staged prefix is the delete target"
        );

        let live = state_with_active_run(prefix);
        assert!(
            cleanup_target(&plan, &store, &live).is_none(),
            "a run is writing here — the recursive delete must be refused"
        );
    }

    /// The recursive delete holds a PREFIX lease, and skips when it cannot get one.
    #[test]
    fn the_cleanup_delete_takes_a_prefix_lease_and_skips_when_another_rivet_holds_it() {
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(&dir);
        let prefix = "gs://b/base";
        let state = StateStore::open_in_memory().unwrap();
        let mut plan = plan_at(LoadMode::Full, prefix);
        plan.load.cleanup_source = true;

        let (target, lease) =
            cleanup_target_leased(&plan, &store, &state, &[], Some(&Default::default()));
        assert_eq!(target.map(|(_, c)| c.keys), Some(Vec::new()));
        assert!(
            lease.is_some(),
            "the delete must HOLD the prefix, not merely check it"
        );

        let (blocked, no_lease) =
            cleanup_target_leased(&plan, &store, &state, &[], Some(&Default::default()));
        assert!(
            blocked.is_none() && no_lease.is_none(),
            "a prefix another rivet holds must not be wiped: {:?}",
            blocked.map(|(_, k)| k)
        );

        drop(lease);
        let (again, _) =
            cleanup_target_leased(&plan, &store, &state, &[], Some(&Default::default()));
        assert_eq!(
            again.map(|(_, c)| c.keys),
            Some(Vec::new()),
            "the lease is released with its holder — the next load cleans up normally"
        );
    }

    #[test]
    fn cleanup_may_remove_loaded_runs_and_superseded_full_runs_never_unloaded_ones() {
        let listed = || {
            vec![
                (
                    "p/manifest-old.json".to_string(),
                    success_manifest("old", "a.parquet"),
                ),
                (
                    "p/manifest-now.json".to_string(),
                    success_manifest("now", "b.parquet"),
                ),
                (
                    "p/manifest-late.json".to_string(),
                    success_manifest("late", "c.parquet"),
                ),
            ]
        };
        let ids = |v: Vec<(String, crate::manifest::RunManifest)>| -> Vec<String> {
            v.into_iter().map(|(_, m)| m.run_id).collect()
        };
        let loaded: std::collections::HashSet<String> = ["old".to_string()].into();
        let loading = ["now".to_string()];
        assert_eq!(
            ids(cleanable_runs(listed(), &loaded, &loading, LoadMode::Cdc)),
            vec!["old", "now"],
            "a run written after this load's read is not its to delete"
        );
        assert_eq!(
            ids(cleanable_runs(
                listed(),
                &Default::default(),
                &loading,
                LoadMode::Full
            )),
            vec!["old", "now", "late"],
            "a full load supersedes every earlier run"
        );
    }

    #[test]
    fn a_load_that_cannot_tell_who_is_writing_deletes_nothing() {
        let markers: std::collections::HashSet<String> = ["m".to_string()].into();
        assert_eq!(still_writing(&None, &markers), None);
        let at_fetch = Some(["a".to_string()].into());
        assert_eq!(
            still_writing(&at_fetch, &markers),
            Some(["a".to_string(), "m".to_string()].into()),
            "the ledger's writers and the bucket's markers both spare a run"
        );
    }

    /// Orphan GC over a real store, both directions.
    #[test]
    fn gc_collects_an_unmanifested_part_only_while_no_run_is_writing() {
        let prefix = "gs://b/base";
        let orphan = "base/part-000000.parquet";

        let dir = tempfile::tempdir().unwrap();
        write_at(&dir, orphan, b"rows");
        let live = state_with_active_run(prefix);
        maybe_gc_orphans(&fs_store(&dir), &plan_at(LoadMode::Full, prefix), &live);
        assert!(
            dir.path().join(orphan).exists(),
            "an unmanifested part under a LIVE run must survive gc — deleting it loses data \
             the source side has already advanced past"
        );

        let idle = StateStore::open_in_memory().unwrap();
        maybe_gc_orphans(&fs_store(&dir), &plan_at(LoadMode::Full, prefix), &idle);
        assert!(
            !dir.path().join(orphan).exists(),
            "with no run active, an unmanifested part is crash debris and must be collected"
        );
    }

    fn cdc_manifest_at(
        dir: &tempfile::TempDir,
        run: &str,
        started: &str,
        family: &str,
        mode: &str,
    ) {
        let mut m = success_manifest(run, "base/kept.parquet");
        m.started_at = started.into();
        m.export_family = family.into();
        m.export_name = family.into();
        m.mode = mode.into();
        write_at(dir, "base/kept.parquet", b"rows");
        write_at(
            dir,
            &format!("base/manifest-{run}.json"),
            &serde_json::to_vec(&m).unwrap(),
        );
    }

    #[test]
    fn gc_and_the_prefix_gate_spare_a_cdc_run_no_ledger_row_accounts_for() {
        let prefix = "gs://b/base";
        let orphan = "base/part-000009.parquet";
        let dir = tempfile::tempdir().unwrap();
        cdc_manifest_at(&dir, "cdc-rolling", "2026-08-21T00:00:00Z", "orders", "cdc");
        write_at(&dir, orphan, b"rows");
        let foreign = StateStore::open_in_memory().unwrap();

        assert!(
            prefix_has_active_run(&fs_store(&dir), prefix, &foreign),
            "a CDC run with a manifest and no ledger row may still be writing: the prefix gate must say so"
        );
        maybe_gc_orphans(&fs_store(&dir), &plan_at(LoadMode::Full, prefix), &foreign);
        assert!(
            dir.path().join(orphan).exists(),
            "gc must spare an unmanifested part beside a CDC run no ledger row accounts for"
        );

        foreign
            .runs()
            .begin_run_under_lease(
                "cdc-rolling",
                "orders",
                "src",
                "gs://b/base/",
                "2026-08-21T00:00:00Z",
            )
            .unwrap();
        foreign
            .runs()
            .finish_run("cdc-rolling", "success", "2026-08-21T00:05:00Z")
            .unwrap();
        assert!(!prefix_has_active_run(&fs_store(&dir), prefix, &foreign));
        maybe_gc_orphans(&fs_store(&dir), &plan_at(LoadMode::Full, prefix), &foreign);
        assert!(
            !dir.path().join(orphan).exists(),
            "with the run's terminal ledger row, the part is crash debris and is collected"
        );
    }

    #[test]
    fn gc_and_the_prefix_gate_treat_a_batch_manifest_without_a_row_as_idle() {
        let prefix = "gs://b/base";
        let orphan = "base/part-000009.parquet";
        let dir = tempfile::tempdir().unwrap();
        cdc_manifest_at(
            &dir,
            "batch-done",
            "2026-08-21T00:00:00Z",
            "orders",
            "batch",
        );
        write_at(&dir, orphan, b"rows");
        let foreign = StateStore::open_in_memory().unwrap();
        assert!(!prefix_has_active_run(&fs_store(&dir), prefix, &foreign));
        maybe_gc_orphans(&fs_store(&dir), &plan_at(LoadMode::Full, prefix), &foreign);
        assert!(!dir.path().join(orphan).exists());
    }

    #[test]
    fn only_the_newest_cdc_run_of_a_family_counts_as_writing() {
        let dir = tempfile::tempdir().unwrap();
        cdc_manifest_at(&dir, "old", "2026-08-21T00:00:00Z", "orders", "cdc");
        cdc_manifest_at(&dir, "new", "2026-08-22T00:00:00Z", "orders", "cdc");
        cdc_manifest_at(&dir, "other", "2026-08-20T00:00:00Z", "items", "cdc");
        cdc_manifest_at(&dir, "tie-a", "2026-08-23T00:00:00Z", "tied", "cdc");
        cdc_manifest_at(&dir, "tie-b", "2026-08-23T00:00:00Z", "tied", "cdc");
        cdc_manifest_at(&dir, "bad-time", "not-a-time", "bad", "cdc");
        let keyed =
            crate::load::reconcile::fetch_manifests_keyed(&fs_store(&dir), "gs://b/base").unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let mut got: Vec<String> = crate::load::staging::bucket_writers(&state, &keyed)
            .into_iter()
            .collect();
        got.sort();
        assert_eq!(got, ["bad-time", "new", "other", "tie-a", "tie-b"]);
    }

    #[test]
    fn gc_retires_a_running_marker_whose_run_the_ledger_says_is_over() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = "gs://b/base";
        let mut marker = success_manifest("run-dead", "part-0.parquet");
        marker.status = crate::manifest::ManifestStatus::Running;
        marker.parts.clear();
        marker.part_count = 0;
        marker.row_count = 0;
        let key = "base/manifest-run-dead.json";
        write_at(&dir, key, &serde_json::to_vec(&marker).unwrap());
        let state = StateStore::open_in_memory().unwrap();
        state
            .runs()
            .begin_run("run-dead", "orders", prefix, "2026-08-21T00:00:00Z")
            .unwrap();
        state
            .runs()
            .finish_run("run-dead", "failed", "2026-08-21T01:00:00Z")
            .unwrap();

        maybe_gc_orphans(&fs_store(&dir), &plan_at(LoadMode::Full, prefix), &state);

        assert!(
            !dir.path().join(key).exists(),
            "a marker nothing supersedes is still dead once the ledger closed its run"
        );
    }

    /// The warehouse table belongs to ONE source.
    #[test]
    fn conflicting_source_ident_names_a_different_source_and_only_that() {
        assert!(
            conflicting_source_ident("mysql:orders", &["mysql".to_string()]).is_none(),
            "a bare prior of the same engine is not another source"
        );
        assert!(
            conflicting_source_ident("mysql", &["mysql:orders".to_string()]).is_none(),
            "a bare carrier of the same engine is not another source"
        );
        assert_eq!(
            conflicting_source_ident("mysql:orders", &["postgres".to_string()]).map(String::as_str),
            Some("postgres"),
            "a bare identity of a DIFFERENT engine is still evidence"
        );
        assert_eq!(
            conflicting_source_ident("mysql:app.orders", &["mysql:app.payments".to_string()])
                .map(String::as_str),
            Some("mysql:app.payments"),
            "a different qualified table of the same engine is another source"
        );

        let mine = "postgres:public.orders";
        assert!(
            conflicting_source_ident(mine, &[]).is_none(),
            "a table nothing was loaded into yet accepts this source"
        );
        assert!(
            conflicting_source_ident(mine, &[mine.to_string()]).is_none(),
            "the SAME source must keep loading into its own table"
        );
        assert_eq!(
            conflicting_source_ident(mine, &[mine.to_string(), "mysql:app.orders".to_string()])
                .map(String::as_str),
            Some("mysql:app.orders"),
            "a second source must be named, not silently overwritten"
        );
        assert!(
            conflicting_source_ident("", &["mysql:app.orders".to_string()]).is_none(),
            "an artifact written before the ledger recorded an identity reads as UNKNOWN and \
             must never block — an upgrade may not start refusing yesterday's loads"
        );
    }

    /// One prefix under one export name is refused by `ensure_single_source`, and `dataset:` is a BigQuery-only key, so the refusal offers neither.
    #[test]
    fn the_cross_source_refusal_offers_only_a_remedy_the_product_accepts() {
        let msg = source_conflict_refusal("d.orders", "postgres:public.orders", "mysql:app.orders");
        assert!(
            msg.ends_with(
                "both commands would report success. Give this source its own target table."
            ),
            "{msg}"
        );
        assert!(!msg.contains("one export name and one prefix"), "{msg}");
        assert!(!msg.contains("`dataset:`"), "{msg}");
    }

    /// A run still WRITING into the prefix stays retryable.
    #[test]
    fn only_finished_runs_are_recorded_as_consumed() {
        let read = ["r1".to_string(), "r2".to_string()];
        let none: std::collections::HashSet<String> = Default::default();
        assert_eq!(consumable_run_ids(&read, &none), vec!["r1", "r2"]);
        let active: std::collections::HashSet<String> = ["r2".to_string()].into_iter().collect();
        assert_eq!(
            consumable_run_ids(&read, &active),
            vec!["r1"],
            "r2 is still writing — recording it consumed strands every part it writes later"
        );
        let all: std::collections::HashSet<String> = read.iter().cloned().collect();
        assert!(consumable_run_ids(&read, &all).is_empty());
    }

    /// The note about in-flight runs exists only when there ARE some.
    #[test]
    fn active_run_note_speaks_only_when_runs_are_still_writing() {
        assert_eq!(active_run_note(0, "gs://b/base"), None);
        let note = active_run_note(2, "gs://b/base").expect("two active runs must be announced");
        assert!(note.contains('2') && note.contains("gs://b/base"), "{note}");
        assert!(note.contains("cannot be shown finished"), "{note}");
        assert!(
            note.contains("point the load at the state DB the extract writes"),
            "{note}"
        );
    }

    /// The up-to-date line names the right load.
    #[test]
    fn up_to_date_label_names_cdc_and_only_cdc() {
        assert_eq!(up_to_date_label(LoadMode::Cdc), "cdc load");
        for batch in [LoadMode::Full, LoadMode::Incremental] {
            assert_eq!(up_to_date_label(batch), "load", "{batch:?}");
        }
    }

    /// The success traces, against HAND-WRITTEN expected strings.
    #[test]
    fn done_lines_render_the_whole_integrity_chain() {
        let inputs = LoadInputs {
            integrity: load::reconcile::LoadIntegrity {
                source_rows: Some(100),
                file_rows: 100,
                manifests: 2,
            },
            uris: vec!["gs://b/base/part-000000.parquet".into()],
            source_run_ids: vec!["r1".into()],
            source_ident: "postgres:public.orders".into(),
            active_at_fetch: Some(Default::default()),
            marker_active: Default::default(),
            runs: Vec::new(),
            specs: Vec::new(),
            cleanable: Vec::new(),
            ownership: load::Ownership::Own,
            first_load: false,
            renames: Default::default(),
        };

        let appended = load::CdcLoadReport {
            rows_appended: 40,
            changes_table: "p.d.orders__changes".into(),
            target: "p.d.orders".into(),
            target_kind: load::ChangelogTarget::View,
            source_cleaned: false,
            baseline: None,
        };
        assert_eq!(
            cdc_done_line(&inputs.integrity, &appended),
            "  integrity ✓ source 100 → files 100 → appended 40 to p.d.orders__changes | \
             current-state view p.d.orders"
        );
        assert_eq!(
            cdc_ok_line(&appended),
            "40 row(s) appended to `p.d.orders__changes` | current-state view `p.d.orders`"
        );

        let buffered = load::CdcLoadReport {
            target_kind: load::ChangelogTarget::Base,
            ..appended.clone()
        };
        assert_eq!(
            cdc_done_line(&inputs.integrity, &buffered),
            "  integrity ✓ source 100 → files 100 → base p.d.orders | buffered 40 row(s) into \
             p.d.orders__changes",
            "the base layout names the base, never a view"
        );
        assert_eq!(
            cdc_ok_line(&buffered),
            "40 change row(s) buffered into `p.d.orders__changes` — `rivet compact` merges them \
             into `p.d.orders`"
        );
        let idle = load::CdcLoadReport {
            rows_appended: 0,
            ..buffered.clone()
        };
        assert_eq!(
            cdc_ok_line(&idle),
            "no changes buffered by this load into `p.d.orders__changes`; `rivet compact` has \
             nothing new for `p.d.orders`",
            "an idle drain must not promise a merge of nothing"
        );

        let cleaned = load::CdcLoadReport {
            source_cleaned: true,
            ..appended
        };
        assert_eq!(
            cdc_done_line(&inputs.integrity, &cleaned),
            "  integrity ✓ source 100 → files 100 → appended 40 to p.d.orders__changes | \
             current-state view p.d.orders (source cleaned)",
            "a load that deleted the staged Parquet must SAY so — the prefix is empty now"
        );

        let full = load::LoadReport {
            rows_loaded: 100,
            target_table: "p.d.orders".into(),
            source_cleaned: false,
        };
        assert_eq!(
            full_done_line(&inputs.integrity, &full),
            "  integrity ✓ source 100 → files 100 → warehouse 100 rows in p.d.orders"
        );
        assert_eq!(
            full_done_line(
                &inputs.integrity,
                &load::LoadReport {
                    source_cleaned: true,
                    ..full
                }
            ),
            "  integrity ✓ source 100 → files 100 → warehouse 100 rows in p.d.orders \
             (source cleaned)"
        );
    }

    /// The generated correlation id is pure lowercase hex ending in this process's pid.
    #[test]
    fn generated_run_id_is_lowercase_hex_ending_in_the_pid() {
        let id = generate_run_id();
        assert!(
            id.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_uppercase()),
            "must survive both warehouses' tag sanitizers unchanged: {id}"
        );
        assert!(
            id.ends_with(&format!("{:08x}", std::process::id())),
            "the id carries THIS process's pid, so two concurrent loads cannot collide: {id}"
        );
        assert!(
            id.len() > 8,
            "a pid alone is not a per-invocation id — the microsecond stamp is missing: {id}"
        );
    }
}

#[cfg(test)]
mod address_tests {
    /// A load names the object it writes, a compact the base it writes and the buffer it reads, each through the loader's own `fqtn`.
    #[test]
    fn each_command_names_what_it_works_on_by_its_loaders_fqtn() {
        use crate::load::plan::{CdcLayout, LoadMode};
        use crate::load::result::Address;
        use crate::load_tests::test_plan;
        let at = |target: &str, buffer: Option<&str>| Address {
            target: target.into(),
            buffer: buffer.map(str::to_string),
        };
        let full = test_plan(LoadMode::Full, "gs://b/p/");
        let log = test_plan(LoadMode::Cdc, "gs://b/p/");
        let mut base = test_plan(LoadMode::Incremental, "gs://b/p/");
        base.layout = CdcLayout::BaseAndBuffer;
        let address = crate::load::orchestrate::address_of;
        assert_eq!(address(&full, "r", "loaded"), at("p.d.orders", None));
        assert_eq!(
            address(&log, "r", "loaded"),
            at("p.d.orders__changes", None)
        );
        assert_eq!(
            address(&base, "r", "loaded"),
            at("p.d.orders__changes", None)
        );
        assert_eq!(address(&full, "r", "compacted"), at("p.d.orders", None));
        assert_eq!(address(&log, "r", "compacted"), at("p.d.orders", None));
        let mut snowflake = test_plan(LoadMode::Full, "gs://b/p/");
        snowflake.load.target = crate::load::plan::LoadTarget::Snowflake {
            account: "a".into(),
            user: "u".into(),
            private_key_path: "/k.p8".into(),
            role: None,
            warehouse: "w".into(),
            database: "DB".into(),
            schema: "SC".into(),
            storage_integration: "i".into(),
        };
        let journals = crate::load::orchestrate::journals_of(&[full.clone(), snowflake.clone()]);
        let ids = |j: &crate::load::result::JobJournal| {
            let result: crate::load::result::TableResult = crate::load::result::table_result(
                "e",
                "t",
                &at("t", None),
                "loaded",
                &Ok(crate::load::result::TableDone::Skipped("up_to_date")),
                j,
            );
            result.warehouse_job_ids
        };
        assert_eq!(
            journals.iter().map(ids).collect::<Vec<_>>(),
            [Some(vec![]), None],
            "BigQuery names its jobs, Snowflake none"
        );
        assert_eq!(address(&snowflake, "r", "loaded"), at("DB.SC.orders", None));
        assert_eq!(
            address(&base, "r", "compacted"),
            at("p.d.orders", Some("p.d.orders__changes"))
        );
    }
}

mod filled_columns_tests {
    use crate::load::plan::{LoadMode, LoadTarget};
    use crate::manifest::{ColumnFill, RunManifest};
    use crate::types::FillValue;
    use rivet_load::facade::load::orchestrate::filled_specs;

    /// A run that says `column`'s earlier rows hold `value`.
    fn said(column: &str, value: &str) -> (String, RunManifest) {
        let mut run = crate::load_tests::driver::run_manifest("r", "x.parquet");
        run.filled_columns = Some(vec![ColumnFill {
            column: column.into(),
            value: FillValue::Text(value.into()),
        }]);
        (String::new(), run)
    }

    /// A told value reaches the column of a ClickHouse load; a warehouse that cannot show it refuses by code, unless the load has no such column.
    #[test]
    fn a_told_value_reaches_clickhouse_and_is_refused_where_it_cannot_land() {
        let mut plan = crate::load_tests::test_plan(LoadMode::Cdc, "gs://b/p/");
        plan.specs = crate::load_tests::driver::spec_ok();
        let runs = [said("id", "7"), said("gone", "1")];
        let none = Default::default();
        plan.mode = LoadMode::Incremental;
        let left_null = filled_specs(&plan, &runs, &none).unwrap();
        assert_eq!(left_null[0].fill, None, "a warning, not a refusal");
        plan.mode = LoadMode::Cdc;
        let err = filled_specs(&plan, &runs, &none).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED", 5);
        assert!(format!("{err:#}").contains("column(s) id were"), "{err:#}");
        assert!(
            filled_specs(&plan, &runs[1..], &none).unwrap()[0]
                .fill
                .is_none()
        );
        plan.load.target = LoadTarget::Clickhouse {
            url: "http://127.0.0.1:1".into(),
            database: "d".into(),
            user: "u".into(),
            password_env: "RIVET_CH_WIRE_TEST_PASSWORD".into(),
            named_collection: None,
            ca_file: None,
            allow_plaintext: false,
        };
        let specs = filled_specs(&plan, &runs, &none).unwrap();
        assert_eq!(specs[0].fill, Some(FillValue::Text("7".into())));
    }
}

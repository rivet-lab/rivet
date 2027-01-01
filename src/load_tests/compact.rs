//! The compaction driver graded over the fake loader.

use rivet_load::facade::load::compact::*;

mod tests {
    use crate::load_tests::compact;
    use rivet_load::facade::load::compact::{compact_gate_of, compact_order_of, compact_preflight};

    use crate::config::load::BaseSupport;
    use crate::load;
    use crate::load::ledger::ledger_status;

    /// Compact's pre-merge stops are journaled as refusals, never as failures.
    #[test]
    fn a_compact_stopped_before_the_merge_is_refused_not_failed() {
        let probe_failed = crate::load_tests::FakeLoader::probe_fails("503 Service Unavailable");
        let err = compact_preflight(&probe_failed, "orders", None)
            .expect_err("a metadata probe that will not answer must stop the compact");
        assert_eq!(
            ledger_status(&err),
            "refused",
            "nothing was merged, so this must not journal `failed`: {err:#}"
        );
        assert!(
            format!("{err:#}").contains("503"),
            "and the real cause survives the wrap: {err:#}"
        );
    }

    #[test]
    fn the_gate_reads_the_base_only_when_a_buffer_exists() {
        use crate::load_tests::fake_loader;
        let no_buffer = fake_loader(0);
        assert!(
            compact_gate_of(&no_buffer, "orders", None).is_ok(),
            "nothing to merge"
        );
        let buffer_without_base =
            fake_loader(0).with_kind("orders__changes", load::ObjectKind::Table);
        assert!(
            compact_gate_of(&buffer_without_base, "orders", None).is_err(),
            "a buffer with no base to merge into is refused"
        );
    }

    #[test]
    fn a_cdc_plan_ranks_by_its_engine_and_any_other_by_its_cursor() {
        use crate::load::cdc::CompactOrder;
        use crate::load::plan::LoadMode;
        use crate::load_tests::test_plan;
        let cdc = test_plan(LoadMode::Cdc, "gs://b/");
        assert_eq!(
            compact_order_of(&cdc, Some(crate::config::SourceType::Postgres)).unwrap(),
            CompactOrder::Cdc(crate::config::SourceType::Postgres)
        );
        assert!(compact_order_of(&cdc, None).is_err());
        let mut inc = test_plan(LoadMode::Incremental, "gs://b/");
        assert!(compact_order_of(&inc, Some(crate::config::SourceType::Postgres)).is_err());
        inc.cursor_column = Some("updated_at".into());
        assert_eq!(
            compact_order_of(&inc, None).unwrap(),
            CompactOrder::Cursor(crate::load::cdc::CursorKey::of("updated_at", &inc.specs))
        );
    }

    /// `rivet compact` merges every base-and-buffer table, CDC or incremental.
    #[test]
    fn compact_passes_by_everything_but_a_base_and_buffer_cdc_table() {
        use crate::load::plan::{CdcLayout, LoadMode};
        assert_eq!(
            compact::compact_skip_reason(
                &LoadMode::Cdc,
                &CdcLayout::BaseAndBuffer,
                BaseSupport::Derived
            ),
            None
        );
        assert!(
            compact::compact_skip_reason(
                &LoadMode::Cdc,
                &CdcLayout::LogAndView,
                BaseSupport::Derived
            )
            .is_some_and(|(word, w)| word == "log_view"
                && w.contains("cdc.backfill:")
                && w.contains("load.layout: base_buffer")
                && !w.contains("initial:"))
        );
        assert!(
            compact::compact_skip_reason(
                &LoadMode::Full,
                &CdcLayout::LogAndView,
                BaseSupport::Derived
            )
            .is_some_and(|(word, w)| word == "full_load" && w.contains("overwrites its table"))
        );
        assert_eq!(
            compact::compact_skip_reason(
                &LoadMode::Incremental,
                &CdcLayout::BaseAndBuffer,
                BaseSupport::Derived
            ),
            None
        );
        assert!(
            compact::compact_skip_reason(
                &LoadMode::Incremental,
                &CdcLayout::LogAndView,
                BaseSupport::Derived
            )
            .is_some_and(|(word, w)| word == "log_view" && w.contains("base_buffer"))
        );
        for mode in [LoadMode::Cdc, LoadMode::Incremental] {
            let (word, why) =
                compact::compact_skip_reason(&mode, &CdcLayout::LogAndView, BaseSupport::Default)
                    .expect("skipped");
            assert_eq!(word, "log_view");
            assert!(
                why.contains("`load.layout: log_view` is written")
                    && !why.contains("backfill")
                    && !why.contains("no `load.layout"),
                "{why}"
            );
        }
        assert_eq!(
            compact::compact_skip_reason(
                &LoadMode::Cdc,
                &CdcLayout::BaseAndBuffer,
                BaseSupport::Default
            ),
            None
        );
        for mode in [LoadMode::Cdc, LoadMode::Incremental] {
            let (word, why) =
                compact::compact_skip_reason(&mode, &CdcLayout::LogAndView, BaseSupport::Never)
                    .expect("skipped");
            assert_eq!(word, "warehouse_never_compacts");
            assert!(
                why.contains("never compacts") && !why.contains("base_buffer"),
                "{why}"
            );
        }
    }
}

mod base_rows_tests {
    use crate::load_tests::compact;

    /// The base's count after a merge is the loader's own count of it.
    #[test]
    fn the_base_rows_after_a_merge_are_the_loaders_count() {
        let loader = crate::load_tests::fake_loader_holding("orders", 7);
        assert_eq!(compact::base_rows_after(&loader, "orders"), Some(7));
    }
}

mod compact_gate_tests {
    use crate::load;
    use crate::load::{ObjectKind, Ownership};
    use rivet_load::facade::load::compact::{
        CompactArgs, CompactGate, compact_gate, run_compacts, several_failed,
    };

    /// Every shape the base can be in when `rivet compact` reaches it.
    #[test]
    fn the_compact_gate_refuses_every_base_that_is_not_rivets_own_table() {
        let go = compact_gate(ObjectKind::Table, Ownership::Own, "p.d.t", "p.d.t__changes");
        assert_eq!(go, CompactGate::Go);

        let unknown = compact_gate(
            ObjectKind::Table,
            Ownership::Unknown,
            "p.d.t",
            "p.d.t__changes",
        );
        let CompactGate::Note(note) = unknown else {
            panic!("a stateless compact proceeds with a note: {unknown:?}")
        };
        assert!(note.contains("no load ledger"), "{note}");

        let unreadable = compact_gate(
            ObjectKind::Table,
            Ownership::Unreadable,
            "p.d.t",
            "p.d.t__changes",
        );
        assert!(
            matches!(unreadable, CompactGate::Refuse(..)),
            "an unreadable ledger must REFUSE, never proceed like a stateless run: {unreadable:?}"
        );
        let CompactGate::Refuse(_, msg) = &unreadable else {
            unreachable!()
        };
        assert!(
            msg.contains("NOT the stateless case"),
            "the refusal must say which of the two empty answers this is: {msg}"
        );

        for (kind, ownership, wanted) in [
            (
                ObjectKind::Absent,
                Ownership::Own,
                "the base table does not exist",
            ),
            (ObjectKind::View, Ownership::Own, "that name is a VIEW"),
            (
                ObjectKind::Other,
                Ownership::Own,
                "neither a table nor a view",
            ),
            (
                ObjectKind::Table,
                Ownership::Foreign,
                "no record of a successful rivet load",
            ),
            (
                ObjectKind::Table,
                Ownership::Unreadable,
                "could not be read",
            ),
        ] {
            let gate = compact_gate(kind, ownership.clone(), "p.d.t", "p.d.t__changes");
            let CompactGate::Refuse(_, msg) = gate else {
                panic!("{kind:?}/{ownership:?} must refuse: {gate:?}")
            };
            assert!(msg.contains(wanted), "{kind:?}/{ownership:?}: {msg}");
            assert!(
                msg.contains("`p.d.t__changes`") && msg.contains("`p.d.t`"),
                "the refusal names both tables: {msg}"
            );
        }
    }

    /// Each compaction refusal carries the code of what the base is, and stays a refusal before any MERGE.
    #[test]
    fn each_compact_refusal_carries_its_code() {
        for (kind, ownership, want, exit) in [
            (
                ObjectKind::Absent,
                Ownership::Own,
                "RIVET_LOAD_COMPACT_BASE_MISSING",
                5,
            ),
            (
                ObjectKind::View,
                Ownership::Own,
                "RIVET_LOAD_TARGET_OBJECT_CONFLICT",
                5,
            ),
            (
                ObjectKind::Other,
                Ownership::Own,
                "RIVET_LOAD_TARGET_OBJECT_CONFLICT",
                5,
            ),
            (
                ObjectKind::Table,
                Ownership::Foreign,
                "RIVET_LOAD_TARGET_NOT_RIVETS",
                5,
            ),
            (
                ObjectKind::Table,
                Ownership::Unreadable,
                "RIVET_LOAD_LEDGER_UNREADABLE",
                1,
            ),
        ] {
            let CompactGate::Refuse(code, msg) =
                compact_gate(kind, ownership.clone(), "p.d.t", "p.d.t__changes")
            else {
                panic!("{kind:?}/{ownership:?} must refuse")
            };
            let e = load::refused(code, msg);
            assert!(e.is::<load::Refused>());
            assert_eq!(
                (
                    crate::error::error_code(&e),
                    crate::error::classify_exit(&e)
                ),
                (Some(want), exit),
                "{kind:?}/{ownership:?}"
            );
        }
    }

    /// Several failed tables are reported on one line carrying the most stop-worthy one's code.
    #[test]
    fn several_failed_compactions_carry_the_representative_code() {
        let failures = vec![
            test_anyhow!("a transient blip"),
            load::refused(
                crate::error::codes::LOAD_COMPACT_BASE_MISSING,
                "no base".to_string(),
            ),
        ];
        let e = several_failed(2, 2, &failures);
        assert_eq!(
            e.to_string(),
            "2 of 2 compacted table(s) failed: a transient blip | no base"
        );
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_COMPACT_BASE_MISSING")
        );
        let by_words = several_failed(1, 2, &failures[..1]);
        assert_eq!(
            crate::error::error_code(&by_words),
            Some("RIVET_RUN_UNITS_FAILED")
        );
    }

    /// The VIEW refusal names the layout lever that actually DECIDES.
    #[test]
    fn the_view_refusal_names_the_written_layout_key_that_overrides_the_derived_one() {
        let gate = compact_gate(ObjectKind::View, Ownership::Own, "p.d.t", "p.d.t__changes");
        let CompactGate::Refuse(_, msg) = gate else {
            panic!("a VIEW base must refuse: {gate:?}")
        };
        assert!(
            msg.contains("`load.layout: log_view`"),
            "the non-destructive escape must name the key that WINS, with its block and \
             its underscore — a message naming only `cdc.backfill:` sends the operator \
             to a no-op on every generated config: {msg}"
        );
        assert!(
            msg.contains("WINS over `cdc.backfill:`"),
            "and it must say WHICH lever wins, or the reader cannot tell why removing \
             the other one changed nothing: {msg}"
        );
    }

    /// A compact of a table the config does not load is refused, not done with nothing merged.
    #[test]
    fn a_compact_of_an_unknown_export_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("rivet.yaml");
        let yaml = "source:\n  type: mysql\n  url: \"mysql://u:p@127.0.0.1:1/app\"\nexports:\n  - name: o\n    \
             table: orders\n    mode: full\n    format: parquet\n    \
             destination: { type: gcs, bucket: b, prefix: p }\n\
             load:\n  target: clickhouse\n  url: \"http://127.0.0.1:1\"\n  database: d\n  user: u\n  password_env: RIVET_TEST_UNSET\n";
        std::fs::write(&config, yaml).unwrap();
        let args = CompactArgs {
            config: config.display().to_string(),
            run_id: None,
            pool: None,
            selection: load::plan::Selection {
                export: Some("absent".into()),
                table: None,
            },
            report: load::result::Report::default(),
            targets: crate::targets::targets(),
        };
        let refused = run_compacts(args).unwrap_err();
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_CLI_EXPORT_UNKNOWN"),
            "{refused:#}"
        );
    }
}

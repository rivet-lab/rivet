//! The ClickHouse loader built the way the target choice builds it.

use crate::load::*;
use anyhow::Result;

    /// build_loader marks a CDC plan's loader as CDC.
    #[test]
    fn build_loader_wires_the_cdc_flag_from_the_plan_mode() {
        crate::host_env::set("RIVET_CH_WIRE_TEST_PASSWORD", "x");
        let mut plan = crate::load::tests::test_plan(crate::load::plan::LoadMode::Cdc, "gs://b/p/");
        plan.load.target = crate::load::plan::LoadTarget::Clickhouse {
            url: "http://127.0.0.1:1".into(),
            database: "d".into(),
            user: "u".into(),
            password_env: "RIVET_CH_WIRE_TEST_PASSWORD".into(),
            named_collection: None,
            ca_file: None,
            allow_plaintext: false,
        };
        let cdc = crate::load::build_loader(&plan, "run", &Default::default());
        let err = cdc
            .adopt_as_changelog("t")
            .expect_err("a CDC log cannot adopt a table");
        assert!(err.is::<crate::load::Refused>(), "{err:#}");
        assert!(
            format!("{err:#}").contains(
                "also set `cdc.initial: snapshot` (or a `cdc.backfill:`) and `rivet run` again \
                 before the load — the stream is already anchored"
            ),
            "{err:#}"
        );
        plan.mode = crate::load::plan::LoadMode::Incremental;
        let inc = crate::load::build_loader(&plan, "run", &Default::default());
        let err = inc
            .adopt_as_changelog("t")
            .expect_err("nothing listens on :1");
        assert!(
            !err.is::<crate::load::Refused>(),
            "an incremental log adopts by RENAME, over HTTP: {err:#}"
        );
    }


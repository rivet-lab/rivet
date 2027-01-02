//! The source-side counters read around a run, and what their growth says.

use crate::pipeline::job::meta_conn::MetaConn;
use crate::pipeline::run;
use crate::pipeline::summary::RunSummary;
use crate::scalar::to_f64;
use crate::source::harm::{HarmCounters, TempSpill};
use crate::state::StateStore;

/// Whether to reopen the run's connection to close the harm bracket.
fn reopen_to_close_the_bracket(opened: bool, answered: bool) -> bool {
    opened && !answered
}

/// Source-harm counters taken before a run window; `close` turns them into the run's deltas.
pub(crate) struct HarmBracket {
    harm: Option<HarmCounters>,
}

impl HarmBracket {
    /// Snapshot on a connection the caller already holds, so the bracket opens none.
    pub(crate) fn open_on(src: Option<&mut (dyn crate::source::Source + '_)>) -> Self {
        Self {
            harm: src.and_then(|s| s.harm_counters()),
        }
    }

    /// Close on the run's metadata connection.
    pub(crate) fn close_on_meta(
        self,
        meta: &mut MetaConn<'_>,
        state: &StateStore,
        summary: &mut RunSummary,
    ) -> Vec<(String, i64)> {
        let mut after = meta.get().and_then(|s| s.harm_counters());
        if reopen_to_close_the_bracket(self.harm.is_some(), after.is_some()) {
            after = meta.reopen().ok().and_then(|s| s.harm_counters());
        }
        self.close_with(after, state, summary)
    }

    /// Close on the same window.
    pub(crate) fn close_on(
        self,
        src: Option<&mut (dyn crate::source::Source + '_)>,
        state: &StateStore,
        summary: &mut RunSummary,
    ) -> Vec<(String, i64)> {
        let after = src.and_then(|s| s.harm_counters());
        self.close_with(after, state, summary)
    }

    /// The close itself, given the counters read at the end of the window.
    fn close_with(
        self,
        after: Option<HarmCounters>,
        state: &StateStore,
        summary: &mut RunSummary,
    ) -> Vec<(String, i64)> {
        let (Some(before), Some(after)) = (self.harm, after) else {
            return Vec::new();
        };
        if let (Some(before), Some(now)) = (before.temp_spill, after.temp_spill) {
            let grown = TempSpill {
                bytes: spill_growth(before.bytes, now.bytes),
                ..now
            };
            summary.temp_spill = Some(grown);
            if let Some(line) =
                spill_warning(&summary.export_name, grown, run::multi_export_concurrent())
            {
                log::warn!(target: "rivet_pipeline::pipeline::job", "{line}");
            }
        }
        let deltas = harm_deltas(&before.named, &after.named);
        if let Err(e) = state
            .metrics()
            .record_harm(&summary.run_id, &summary.export_name, &deltas)
        {
            log::debug!(target: "rivet_pipeline::pipeline::job",
                "'{}': harm metrics write failed (informational): {:#}",
                summary.export_name,
                e
            );
        }
        deltas
    }
}

/// The temp-spill the run gets CREDITED with, from the two snapshots bracketing its window.
fn spill_growth(before: i64, after: i64) -> i64 {
    (after - before).max(0)
}

/// Volume above which a temp-spill is worth a WARN (100 MB).
pub(crate) const LARGE_SPILL: i64 = 100 * 1024 * 1024;

/// The per-export temp-spill warning in the words of its engine; a small spill has none.
fn spill_warning(export_name: &str, spill: TempSpill, beside_others: bool) -> Option<String> {
    (spill.bytes > LARGE_SPILL).then(|| {
        let mb = to_f64(spill.bytes) / (1024.0 * 1024.0);
        (spill.words.warning)(export_name, mb, beside_others)
    })
}

/// Snapshot the broader source-harm counters for the run's source engine.
pub fn harm_snapshot(
    engines: crate::source::engine_interface::Engines,
    source: &crate::config::SourceConfig,
) -> Option<HarmCounters> {
    engines.create_source(source).ok()?.harm_counters()
}

/// Per-metric delta (`after - before`, floored at 0) for counters present in both snapshots.
pub(crate) fn harm_deltas(before: &[(String, i64)], after: &[(String, i64)]) -> Vec<(String, i64)> {
    let bmap: std::collections::HashMap<&str, i64> =
        before.iter().map(|(k, v)| (k.as_str(), *v)).collect();
    after
        .iter()
        .filter_map(|(k, after_v)| {
            bmap.get(k.as_str())
                .map(|b| (k.clone(), (after_v - b).max(0)))
        })
        .collect()
}

/// A one-line run-health DIAGNOSIS for the operator's log.
pub(crate) const SPILL_FLAG_MIN: i64 = 100;

/// What a [`spill_total`] fold counted, so the message can name it truthfully.
pub(crate) struct Spill {
    /// Summed delta across every spill counter the engine reported.
    pub total: i64,
    /// The NOUN for what `total` counts.
    pub unit: &'static str,
}

/// Sum the source-harm deltas that mean "the source had to spill to disk".
pub(crate) fn spill_total(deltas: &[(String, i64)]) -> Spill {
    let sum = |needle: &str| -> i64 {
        deltas
            .iter()
            .filter(|(k, _)| k.contains(needle))
            .map(|(_, v)| *v)
            .sum()
    };
    let tmp_disk = sum("tmp_disk");
    let temp_files = sum("temp_files");
    let unit = match (tmp_disk > 0, temp_files > 0) {
        (true, true) => "disk spills (tmp-disk tables + temp files)",
        (false, true) => "temp-file spills",
        _ => "tmp-disk spills",
    };
    Spill {
        total: tmp_disk + temp_files,
        unit,
    }
}

pub(crate) fn run_diagnosis(
    summary: &RunSummary,
    harm_deltas: &[(String, i64)],
    concurrent_siblings: bool,
) -> Option<String> {
    let mut flags: Vec<String> = Vec::new();
    if summary.reconnects > 0 {
        flags.push(format!(
            "{} reconnect(s) survived (flaky link)",
            summary.reconnects
        ));
    }
    if summary.resumed {
        flags.push("resumed a prior CRASHED run".to_string());
    }
    let Spill {
        total: spills,
        unit: spill_unit,
    } = spill_total(harm_deltas);
    if spills >= SPILL_FLAG_MIN {
        let remedy = match summary.mode.as_str() {
            "chunked" | "keyset" => "lower `chunk_size` (smaller pages) or `tuning.batch_size`",
            _ => "try `mode: chunked`/`chunk_by_key` or a smaller `tuning.batch_size`",
        };
        if concurrent_siblings {
            flags.push(format!(
                "{spills} {spill_unit} server-wide during this export's window — real \
                 source pressure, but the counter is server-global and concurrent \
                 sibling exports share the window, so per-export attribution is \
                 unknown (the run-level harm line carries the whole-window total); \
                 if it tracks this export, {remedy}"
            ));
        } else {
            flags.push(format!(
                "{spills} {spill_unit} server-wide during this export's window — the counter \
                 is server-global, so other sessions' work counts too; if the source is \
                 otherwise quiet this export spilled it: {remedy}"
            ));
        }
    }
    if flags.is_empty() {
        return None;
    }
    Some(format!(
        "export '{}': DIAGNOSIS — {} rows · peak RSS {} MB · {} ms [{}] · retries={} · {}",
        summary.export_name,
        summary.total_rows,
        summary.peak_rss_mb,
        summary.duration_ms,
        summary.status,
        summary.retries,
        flags.join("; "),
    ))
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job::harm::{
        HarmBracket, LARGE_SPILL, harm_deltas, reopen_to_close_the_bracket, run_diagnosis,
        spill_growth, spill_total, spill_warning,
    };
    use crate::pipeline::job::test_support::{meta_holding, scripted, unreachable_source};
    use crate::pipeline::summary::RunSummary;
    use crate::source::harm::{HarmCounters, TEST_SPILL_WORDS, TempSpill};
    use crate::state::StateStore;

    #[test]
    fn run_diagnosis_flags_flaky_link_and_spill_signals_only() {
        let base = || RunSummary {
            export_name: "orders".into(),
            total_rows: 1000,
            peak_rss_mb: 50,
            duration_ms: 2000,
            status: "success".into(),
            ..Default::default()
        };
        assert!(run_diagnosis(&base(), &[], false).is_none());
        let mut s = base();
        s.reconnects = 2;
        s.retries = 3;
        let line = run_diagnosis(&s, &[], false).expect("reconnects must diagnose");
        assert!(line.contains("2 reconnect"), "got: {line}");
        assert!(line.contains("retries=3"), "got: {line}");
        assert!(
            line.contains("[success]"),
            "status must be the resolved one: {line}"
        );
        let mut s = base();
        s.resumed = true;
        assert!(
            run_diagnosis(&s, &[], false)
                .unwrap()
                .contains("resumed a prior CRASHED")
        );
        let line = run_diagnosis(&base(), &[("Created_tmp_disk_tables".into(), 2782)], false)
            .expect("spills must diagnose");
        assert!(line.contains("2782 tmp-disk spills"), "got: {line}");
        assert!(run_diagnosis(&base(), &[("Created_tmp_disk_tables".into(), 5)], false).is_none());
    }

    #[test]
    fn run_diagnosis_spill_remedy_never_suggests_the_strategy_already_running() {
        let with_mode = |mode: &str| RunSummary {
            export_name: "items".into(),
            total_rows: 1000,
            peak_rss_mb: 50,
            duration_ms: 2000,
            status: "success".into(),
            mode: mode.into(),
            ..Default::default()
        };
        let spills = [("Created_tmp_disk_tables".to_string(), 240_i64)];
        for paged in ["keyset", "chunked"] {
            let line =
                run_diagnosis(&with_mode(paged), &spills, false).expect("spills must diagnose");
            assert!(
                !line.contains("mode: chunked") && !line.contains("chunk_by_key"),
                "{paged} export must not be told to switch to a paging it already runs: {line}"
            );
            assert!(
                line.contains("chunk_size") && line.contains("batch_size"),
                "{paged} remedy must name the page/batch levers: {line}"
            );
        }
        for unpaged in ["full", "incremental", "timewindow"] {
            let line =
                run_diagnosis(&with_mode(unpaged), &spills, false).expect("spills must diagnose");
            assert!(
                line.contains("chunk_by_key"),
                "{unpaged} remedy should offer the paging escape: {line}"
            );
        }
    }

    /// Field find (2026-08-13, --pool 5): the spill counter is `SHOW GLOBAL STATUS`.
    #[test]
    fn run_diagnosis_spill_attribution_hedges_under_concurrent_siblings() {
        let s = || RunSummary {
            export_name: "items".into(),
            total_rows: 1000,
            duration_ms: 2000,
            status: "success".into(),
            mode: "keyset".into(),
            ..Default::default()
        };
        let spills = [("Created_tmp_disk_tables".to_string(), 240_i64)];
        let solo = run_diagnosis(&s(), &spills, false).expect("spills must diagnose");
        assert!(
            solo.contains("server-global")
                && solo.contains("otherwise quiet")
                && solo.contains("lower `chunk_size`"),
            "solo attribution names the counter scope and keeps the lever: {solo}"
        );
        let pooled = run_diagnosis(&s(), &spills, true).expect("spills must diagnose");
        assert!(
            pooled.contains("server-global") && pooled.contains("run-level harm"),
            "concurrent attribution must name the counter scope and point at the \
             run-level total: {pooled}"
        );
        assert!(
            !pooled.contains("— the source spilled to disk;"),
            "concurrent line must not carry the solo blame phrasing: {pooled}"
        );
    }

    /// The spill fold must cover EVERY engine that has a spill counter, and name what it counted.
    #[test]
    fn spill_total_counts_every_engines_spill_counter_and_names_the_unit() {
        let mysql = [
            ("Created_tmp_disk_tables".to_string(), 40_i64),
            ("mysql_created_tmp_disk_tables".to_string(), 60_i64),
        ];
        let s = spill_total(&mysql);
        assert_eq!(s.total, 100, "both tmp-disk keys must fold in");
        assert_eq!(s.unit, "tmp-disk spills");

        let pg = [
            ("pg_blks_read".to_string(), 900_000_i64),
            ("pg_blks_hit".to_string(), 5_000_000_i64),
            ("pg_tup_returned".to_string(), 9_000_000_i64),
            ("pg_tup_fetched".to_string(), 800_000_i64),
            ("pg_temp_files".to_string(), 137_i64),
            ("pg_deadlocks".to_string(), 3_i64),
        ];
        let s = spill_total(&pg);
        assert_eq!(s.total, 137, "PG's temp_files IS the spill counter");
        assert_eq!(
            s.unit, "temp-file spills",
            "PG counts FILES — printing MySQL's tmp-disk-table noun for it would \
             misdescribe what was measured"
        );

        let mssql = [
            ("mssql_lock_waits".to_string(), 4_000_i64),
            ("mssql_lock_wait_ms".to_string(), 900_000_i64),
        ];
        assert_eq!(spill_total(&mssql).total, 0);
        let mongo = [
            ("mongo_docs_scanned".to_string(), 10_000_000_i64),
            ("mongo_wt_cache_bytes_read".to_string(), 1_048_576_i64),
        ];
        assert_eq!(spill_total(&mongo).total, 0);
    }

    /// The per-export DIAGNOSIS is the first surface that must see the PG spill.
    #[test]
    fn run_diagnosis_flags_a_postgres_temp_file_spill_in_its_own_words() {
        let s = RunSummary {
            export_name: "events".into(),
            total_rows: 1000,
            duration_ms: 2000,
            status: "success".into(),
            mode: "chunked".into(),
            ..Default::default()
        };
        let pg = [
            ("pg_temp_files".to_string(), 150_i64),
            ("pg_tup_returned".to_string(), 9_000_000_i64),
        ];
        let line = run_diagnosis(&s, &pg, false).expect("a PG temp-file spill must diagnose");
        assert!(
            line.contains("150 temp-file spills"),
            "PG spill must be counted and named as temp FILES: {line}"
        );
        assert!(
            !line.contains("tmp-disk"),
            "must not print MySQL's unit for a PG temp_files count: {line}"
        );
        let quiet = [("pg_temp_files".to_string(), 99_i64)];
        assert!(run_diagnosis(&s, &quiet, false).is_none());
    }

    /// The bracket arithmetic itself — what the run is CREDITED with spilling.
    #[test]
    fn the_bracket_reopens_only_when_it_opened_and_the_held_connection_went_quiet() {
        assert!(
            reopen_to_close_the_bracket(true, false),
            "opened, then the connection died"
        );
        assert!(
            !reopen_to_close_the_bracket(true, true),
            "the held connection still answers"
        );
        assert!(
            !reopen_to_close_the_bracket(false, false),
            "nothing to close: never opened"
        );
        assert!(!reopen_to_close_the_bracket(false, true));
    }

    /// Only growth above the floor is warned of, and a counter reset in mid-run credits nothing.
    #[test]
    fn a_spill_is_the_windows_growth_and_warns_above_the_floor_alone() {
        assert_eq!(spill_growth(3, 7), 4);
        assert_eq!(spill_growth(9, 1), 0);
        let warned = |bytes| {
            let words = &TEST_SPILL_WORDS;
            spill_warning("orders", TempSpill { bytes, words }, true)
        };
        assert_eq!(warned(LARGE_SPILL), None);
        assert_eq!(
            warned(LARGE_SPILL + 1).as_deref(),
            Some("orders: 100.0 MB, true")
        );
    }

    #[test]
    fn harm_deltas_subtracts_matched_counters() {
        let before = vec![
            ("pg_tup_returned".to_string(), 100),
            ("pg_blks_read".to_string(), 5),
        ];
        let after = vec![
            ("pg_tup_returned".to_string(), 150),
            ("pg_blks_read".to_string(), 9),
        ];
        let mut got = harm_deltas(&before, &after);
        got.sort();
        assert_eq!(
            got,
            vec![
                ("pg_blks_read".to_string(), 4),
                ("pg_tup_returned".to_string(), 50)
            ]
        );
    }

    #[test]
    fn harm_deltas_floors_counter_reset_at_zero() {
        let before = vec![("pg_tup_returned".to_string(), 1_000)];
        let after = vec![("pg_tup_returned".to_string(), 40)];
        assert_eq!(
            harm_deltas(&before, &after),
            vec![("pg_tup_returned".to_string(), 0)]
        );
    }

    #[test]
    fn harm_deltas_intersects_counter_names() {
        let before = vec![("shared".to_string(), 10), ("only_before".to_string(), 1)];
        let after = vec![("shared".to_string(), 25), ("only_after".to_string(), 7)];
        assert_eq!(
            harm_deltas(&before, &after),
            vec![("shared".to_string(), 15)]
        );
    }

    /// Deltas that carry both engines' spill counters are summed and named for both.
    #[test]
    fn a_mixed_spill_is_summed_and_named_for_both_counters() {
        let both = [
            ("mysql_created_tmp_disk_tables".to_string(), 40_i64),
            ("pg_temp_files".to_string(), 2_i64),
        ];
        let spill = spill_total(&both);
        assert_eq!(spill.total, 42);
        assert_eq!(spill.unit, "disk spills (tmp-disk tables + temp files)");
    }

    /// Closing the bracket credits the temp spill to the summary and records every other counter's growth.
    #[test]
    fn closing_the_harm_bracket_records_the_windows_growth_and_credits_the_temp_spill() {
        let snapshot = |files: i64, returned: i64, temp_bytes: i64| HarmCounters {
            named: vec![
                ("pg_temp_files".to_string(), files),
                ("pg_tup_returned".to_string(), returned),
            ],
            temp_spill: Some(TempSpill {
                bytes: temp_bytes,
                words: &TEST_SPILL_WORDS,
            }),
        };
        let state = StateStore::open_in_memory().unwrap();
        let mut summary = RunSummary::stub_for_testing("run-harm", "orders");
        let bracket = HarmBracket {
            harm: Some(snapshot(3, 100, 1000)),
        };
        let deltas = bracket.close_with(Some(snapshot(5, 150, 4000)), &state, &mut summary);
        let grew = vec![
            ("pg_temp_files".to_string(), 2),
            ("pg_tup_returned".to_string(), 50),
        ];
        assert_eq!(deltas, grew);
        assert_eq!(summary.temp_spill.map(|spill| spill.bytes), Some(3000));
        assert_eq!(state.metrics().harm_rows_for_test("run-harm"), grew);

        for (before, after) in [
            (None, Some(snapshot(5, 150, 4000))),
            (Some(snapshot(3, 100, 1000)), None),
        ] {
            let mut summary = RunSummary::stub_for_testing("run-half", "orders");
            let deltas = HarmBracket { harm: before }.close_with(after, &state, &mut summary);
            assert_eq!(deltas, Vec::new());
            assert_eq!(summary.temp_spill, None);
            assert_eq!(state.metrics().harm_rows_for_test("run-half"), Vec::new());
        }
    }

    /// The bracket closes on the counters its own connection answers, and on none when the window has no connection.
    #[test]
    fn a_harm_bracket_closes_on_the_connection_it_is_given() {
        let state = StateStore::open_in_memory().unwrap();
        let counted = |n: i64| vec![("pg_tup_returned".to_string(), n)];
        let opened = || HarmBracket {
            harm: Some(counted(100).into()),
        };
        let source = || scripted(Ok(None), vec![]).harm_with(move || Some(counted(150).into()));
        let mut summary = RunSummary::stub_for_testing("run-close", "orders");

        let mut src = source();
        let deltas = opened().close_on(Some(&mut src), &state, &mut summary);
        assert_eq!(deltas, counted(50));
        assert_eq!(opened().close_on(None, &state, &mut summary), Vec::new());

        let cfg = unreachable_source();
        let mut meta = meta_holding(&cfg, source());
        let deltas = opened().close_on_meta(&mut meta, &state, &mut summary);
        assert_eq!(deltas, counted(50));
    }
}

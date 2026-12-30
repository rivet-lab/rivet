//! The key ranges of a parallel run: planned, stored, and what of them a resume still reads.

use crate::error::Result;
use crate::pipeline::keyset::boundaries::ceiling_past;
use crate::plan::{KeysetPlan, ResolvedRunPlan};
use crate::scalar::{count_usize, to_i64};
use crate::source::Source;
use crate::state::StateStore;

/// The run's `cursor_high` (forensics v18): the max key of the HIGHEST-index range that produced data.
pub(super) fn highest_range_max(range_maxes: Vec<Option<String>>) -> Option<String> {
    range_maxes.into_iter().rev().flatten().next()
}

/// Keep `key` as the highest key range `at` delivered.
pub(super) fn record_range_max(
    maxes: &std::sync::Mutex<Vec<Option<String>>>,
    at: usize,
    key: Option<String>,
) -> Result<()> {
    let mut maxes = maxes.lock().unwrap_or_else(|e| e.into_inner());
    let planned = maxes.len();
    let slot = maxes.get_mut(at).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            format!("keyset: range {at} finished, but {planned} were planned"),
        )
    })?;
    *slot = key;
    Ok(())
}

/// The per-range high-water keys a run starts from.
pub(super) fn seeded_range_max(
    total: usize,
    committed: Vec<(usize, Option<String>)>,
) -> Vec<Option<String>> {
    let mut max = vec![None; total];
    for (idx, key) in committed {
        if let Some(slot) = max.get_mut(idx) {
            *slot = seeded!(
                "resumed-run-cursor-below-its-maximum",
                key.filter(|_| false),
                key
            );
        }
    }
    max
}

/// Pure partitioning half of [`sample_parallel_ranges`] (#161).
pub(super) fn partition_ranges(
    bounds: &[String],
    floor: Option<&str>,
    ceil: Option<&str>,
) -> Vec<StoredRange> {
    let mut ranges = Vec::with_capacity(bounds.len() + 1);
    let mut prev: Option<String> = floor.map(str::to_string);
    for (i, b) in bounds.iter().enumerate() {
        ranges.push((i, prev.clone(), Some(b.clone()), false));
        prev = Some(b.clone());
    }
    let last = ranges.len();
    ranges.push((last, prev, ceil.map(str::to_string), false));
    ranges
}

/// Sampled ranges as the worker seeks them: a composite key's lead-column bounds become one-value key tuples.
pub(super) fn lead_bounds(ranges: Vec<StoredRange>, key_rest: &[String]) -> Vec<StoredRange> {
    if key_rest.is_empty() {
        return ranges;
    }
    let tuple = |v: Option<String>| v.map(|v| serde_json::json!([v]).to_string());
    ranges
        .into_iter()
        .map(|(i, lo, hi, done)| (i, tuple(lo), tuple(hi), done))
        .collect()
}

/// What a resumed full pass reads past a last, open-ended range the crashed run committed.
#[derive(Debug, PartialEq, Eq)]
enum UnreadTail {
    /// The keys above the highest key that range delivered.
    Past(String),
    /// The range again: it recorded no highest key (it was empty, or a rivet that did not record one committed it).
    Again,
}

/// The tail a resumed run still owes: `None` unless its last range is open-ended and committed.
fn unread_tail(ranges: &[crate::state::KeysetRangeRow]) -> Option<UnreadTail> {
    let last = ranges.last().filter(|r| {
        seeded!(
            "resumed-parallel-keyset-stops-at-its-last-range",
            !r.done,
            r.done
        ) && r.hi.is_none()
    })?;
    Some(match &last.max_key {
        Some(key) => UnreadTail::Past(key.clone()),
        None => UnreadTail::Again,
    })
}

/// The range a parallel-keyset part belongs to, read from the `_pk_w<range>_<page>` its name ends with.
fn range_of_part(file_name: &str) -> Option<i64> {
    let stem = file_name.rsplit_once('.').map_or(file_name, |(s, _)| s);
    let stem = match stem.rsplit_once("_p") {
        Some((head, n)) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => head,
        _ => stem,
    };
    let (head, page) = stem.rsplit_once('_')?;
    let (_, range) = head.rsplit_once("_pk_w")?;
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    (digits(page) && digits(range))
        .then(|| range.parse().ok())
        .flatten()
}

/// The ranges of `run_id` that logged a part.
pub(super) fn ranges_with_parts(
    st: &StateStore,
    run_id: &str,
) -> Result<std::collections::BTreeSet<i64>> {
    Ok(st
        .parts()
        .list_files_for_run(run_id)?
        .iter()
        .filter_map(|f| range_of_part(&f.file_name))
        .collect())
}

/// Read again every range marked done that logged no part: it was empty, or the mark is not its commit's.
fn reopen_ranges_without_parts(
    st: &StateStore,
    export_name: &str,
    run_id: &str,
    ranges: &mut [crate::state::KeysetRangeRow],
) -> Result<()> {
    let with_parts = ranges_with_parts(st, run_id)?;
    for range in ranges {
        let unlogged = range.done && !with_parts.contains(&range.range_index);
        if seeded!("resumed-keyset-trusts-its-done-marks", false, unlogged) {
            st.keyset_ranges()
                .reopen_keyset_range(export_name, run_id, range.range_index)?;
            range.done = false;
        }
    }
    Ok(())
}

/// Plan what a resumed full pass still owes past its committed last range, so rows that arrived above it since the crash are read.
fn plan_unread_tail(
    st: &StateStore,
    export_name: &str,
    scope: &str,
    run_id: &str,
    key: &str,
    ranges: &mut Vec<crate::state::KeysetRangeRow>,
) -> Result<()> {
    let Some(tail) = unread_tail(ranges) else {
        return Ok(());
    };
    match tail {
        UnreadTail::Past(top) => {
            let range_index = to_i64(ranges.len());
            st.keyset_ranges().append_keyset_range(
                export_name,
                scope,
                run_id,
                key,
                range_index,
                &top,
            )?;
            ranges.push(crate::state::KeysetRangeRow {
                range_index,
                lo: Some(top),
                hi: None,
                done: false,
                max_key: None,
            });
        }
        UnreadTail::Again => {
            let range = ranges.last_mut().ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_RUN_INVARIANT,
                    format!("keyset: run {run_id} owes a tail and has no key range"),
                )
            })?;
            let index = range.range_index;
            let parts: Vec<String> = st
                .parts()
                .list_files_for_run(run_id)?
                .into_iter()
                .map(|f| f.file_name)
                .filter(|name| range_of_part(name) == Some(index))
                .collect();
            st.parts().forget_parts(run_id, &parts)?;
            st.keyset_ranges()
                .reopen_keyset_range(export_name, run_id, index)?;
            range.done = false;
        }
    }
    log::info!(
        target: "rivet_pipeline::pipeline::keyset", "export '{export_name}': the last key range of interrupted run {run_id} was committed \
         open-ended — reading the keys the source holds past it now"
    );
    Ok(())
}

/// The stored ranges a resumed run works from: those marked done without a part and the unread tail are pending.
pub(super) fn ranges_to_resume(
    st: &StateStore,
    export_name: &str,
    scope: &str,
    run_id: &str,
    key: &str,
) -> Result<Vec<crate::state::KeysetRangeRow>> {
    let mut stored = st
        .keyset_ranges()
        .load_keyset_ranges(export_name, run_id, key)?;
    reopen_ranges_without_parts(st, export_name, run_id, &mut stored)?;
    plan_unread_tail(st, export_name, scope, run_id, key, &mut stored)?;
    Ok(stored)
}

/// The exclusive low and inclusive high key of a range, `None` for an open end.
pub(super) type KeyBounds = (Option<String>, Option<String>);

/// A stored range: its index, its low and high key and whether it is done.
pub(super) type StoredRange = (usize, Option<String>, Option<String>, bool);

/// The key range an incremental parallel run reads: past `anchor` up to the highest key now, or `None` when no row is past it.
pub(super) fn rows_past(
    src: &mut dyn Source,
    plan: &ResolvedRunPlan,
    kp: &KeysetPlan,
    anchor: Option<String>,
) -> Result<Option<KeyBounds>> {
    let cur_max = ceiling_past(src, plan, &kp.key_column, anchor.as_deref())?;
    if cur_max.is_none() {
        log::info!(
            target: "rivet_pipeline::pipeline::keyset", "export '{}': parallel keyset incremental — no new rows past the anchor, nothing to export",
            plan.export_name
        );
        return Ok(None);
    }
    Ok(Some((anchor, cur_max)))
}

/// The stored ranges of the run to resume, and the highest key each has committed.
pub(super) fn stored_ranges(
    stored: Vec<crate::state::KeysetRangeRow>,
) -> (Vec<StoredRange>, Vec<(usize, Option<String>)>) {
    let index = |r: &crate::state::KeysetRangeRow| count_usize(r.range_index);
    let committed = stored.iter().map(|r| (index(r), r.max_key.clone()));
    let committed = committed.collect();
    let ranges = stored.into_iter().map(|r| (index(&r), r.lo, r.hi, r.done));
    (ranges.collect(), committed)
}

/// Whether the stored ranges of a crashed run cover its key span once and agree with the parts they logged (`with_parts`): numbered from 0, each starting where the one before it ends, open at both ends on a full pass, from `floor` on an incremental one.
pub(super) fn ranges_cover_the_span(
    ranges: &[crate::state::KeysetRangeRow],
    with_parts: &std::collections::BTreeSet<i64>,
    incremental: bool,
    floor: Option<&str>,
) -> bool {
    let (Some(first), Some(last)) = (ranges.first(), ranges.last()) else {
        return false;
    };
    let numbered = (0i64..)
        .zip(ranges)
        .all(|(index, range)| range.range_index == index);
    let joined = ranges.iter().zip(ranges.iter().skip(1)).all(|(a, b)| {
        let end = if a.done && a.hi.is_none() {
            &a.max_key
        } else {
            &a.hi
        };
        end.is_some() && *end == b.lo
    });
    let ends = if incremental {
        last.hi.is_some() && first.lo.as_deref() == floor
    } else {
        last.hi.is_none() && first.lo.is_none()
    };
    let committed = ranges.iter().all(|r| {
        let logged = with_parts.contains(&r.range_index);
        if r.done {
            logged || r.max_key.is_none()
        } else {
            !logged
        }
    });
    numbered && joined && ends && committed
}

/// The `(lo, hi)` pairs of a sampled range list, for `persist_keyset_ranges`.
pub(super) fn lo_hi_pairs(
    ranges: &[(usize, Option<String>, Option<String>, bool)],
) -> Vec<(Option<String>, Option<String>)> {
    ranges
        .iter()
        .map(|(_, lo, hi, _)| (lo.clone(), hi.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::pipeline::keyset;
    use crate::pipeline::keyset::ranges::{
        highest_range_max, lead_bounds, lo_hi_pairs, partition_ranges, ranges_cover_the_span,
        ranges_to_resume, record_range_max, seeded_range_max,
    };
    use crate::state::StateStore;

    /// Three joined ranges `(-inf, 5] (5, 9] (9, +inf)`, the first committed with a part.
    fn three_ranges() -> Vec<crate::state::KeysetRangeRow> {
        let bounds = [(None, Some("5")), (Some("5"), Some("9")), (Some("9"), None)];
        (0i64..)
            .zip(bounds)
            .map(|(range_index, (lo, hi))| crate::state::KeysetRangeRow {
                range_index,
                lo: lo.map(str::to_string),
                hi: hi.map(str::to_string),
                done: range_index == 0,
                max_key: (range_index == 0).then(|| "4".to_string()),
            })
            .collect()
    }

    #[test]
    fn stored_ranges_that_do_not_cover_the_span_once_are_not_resumed() {
        type Edit = fn(&mut Vec<crate::state::KeysetRangeRow>);
        let covers = |edit: Edit, logged: &[i64], incremental, floor| {
            let mut ranges = three_ranges();
            edit(&mut ranges);
            let logged = logged.iter().copied().collect();
            ranges_cover_the_span(&ranges, &logged, incremental, floor)
        };
        let whole: [(&str, Edit, &[i64]); 3] = [
            ("as the crash left them", |_| {}, &[0]),
            ("an empty committed range", |r| r[1].done = true, &[0]),
            (
                "a tail planned past the committed last range",
                |r| {
                    r[2].done = true;
                    r[2].max_key = Some("12".into());
                    r.push(crate::state::KeysetRangeRow {
                        range_index: 3,
                        lo: Some("12".into()),
                        hi: None,
                        done: false,
                        max_key: None,
                    });
                },
                &[0, 2],
            ),
        ];
        for (what, edit, logged) in whole {
            assert!(covers(edit, logged, false, None), "{what}");
        }
        let damaged: [(&str, Edit, &[i64]); 9] = [
            ("no range", |r| r.clear(), &[]),
            ("the first gone", |r| drop(r.remove(0)), &[]),
            ("the middle gone", |r| drop(r.remove(1)), &[0]),
            ("the last gone", |r| drop(r.pop()), &[0]),
            ("a hole", |r| r[1].lo = Some("7".into()), &[0]),
            ("an open middle", |r| r[1].hi = None, &[0]),
            ("a bounded start", |r| r[0].lo = Some("1".into()), &[0]),
            (
                "a committed range pending again",
                |r| r[0].done = false,
                &[0],
            ),
            ("a committed range without its part", |_| {}, &[]),
        ];
        for (what, edit, logged) in damaged {
            assert!(!covers(edit, logged, false, None), "{what}");
        }
        let from_one: Edit = |r| {
            r[0].lo = Some("1".into());
            r[2].hi = Some("20".into());
        };
        assert!(covers(from_one, &[0], true, Some("1")));
        assert!(
            !covers(from_one, &[0], true, Some("0")),
            "not from the cursor"
        );
        assert!(!covers(|_| {}, &[0], true, None), "no upper end");
    }

    #[test]
    fn a_range_marked_done_without_a_part_is_read_again() {
        let st = StateStore::open_in_memory().unwrap();
        let key = |k: &str| Some(k.to_string());
        let pairs = [(None, key("5")), (key("5"), key("9")), (key("9"), None)];
        st.keyset_ranges()
            .persist_keyset_ranges("e", "p", "run", "id", &pairs)
            .unwrap();
        let part = |index: i64| crate::state::KeysetRangePart {
            file_name: format!("e_x_pk_w{index}_0.parquet"),
            rows: 3,
            bytes: 30,
            content_fingerprint: String::new(),
            content_md5: String::new(),
        };
        st.keyset_ranges()
            .commit_keyset_range("run", "e", (0, Some("4")), &[part(0)], "parquet", None)
            .unwrap();
        st.keyset_ranges()
            .commit_keyset_range("run", "e", (1, Some("8")), &[], "parquet", None)
            .unwrap();
        let ranges = ranges_to_resume(&st, "e", "p", "run", "id").unwrap();
        let done =
            |rows: &[crate::state::KeysetRangeRow]| rows.iter().map(|r| r.done).collect::<Vec<_>>();
        assert_eq!(done(&ranges), [true, false, false]);
        assert_eq!(
            done(
                &st.keyset_ranges()
                    .load_keyset_ranges("e", "run", "id")
                    .unwrap()
            ),
            [true, false, false]
        );
    }

    /// P-22: a resumed run's cursor is the highest key of the whole run, the ranges committed before the crash included.
    #[test]
    fn a_resumed_run_counts_the_keys_its_committed_ranges_recorded() {
        let s = |x: &str| Some(x.to_string());
        let seeded = seeded_range_max(4, vec![(0, None), (1, None), (3, s("400")), (9, s("x"))]);
        assert_eq!(seeded, vec![None, None, None, s("400")]);
        let mut after_the_rerun = seeded;
        after_the_rerun[1] = s("225");
        assert_eq!(highest_range_max(after_the_rerun), s("400"));
        assert_eq!(seeded_range_max(2, Vec::new()), vec![None, None]);
    }

    /// A stored range `(lo, hi]` of a parallel keyset run.
    fn stored_range(
        index: i64,
        lo: Option<&str>,
        hi: Option<&str>,
        done: bool,
        max_key: Option<&str>,
    ) -> crate::state::KeysetRangeRow {
        crate::state::KeysetRangeRow {
            range_index: index,
            lo: lo.map(Into::into),
            hi: hi.map(Into::into),
            done,
            max_key: max_key.map(Into::into),
        }
    }

    #[test]
    fn only_a_committed_open_ended_last_range_leaves_a_tail_to_read() {
        use crate::pipeline::keyset::ranges::UnreadTail::{Again, Past};
        let first = stored_range(0, None, Some("100"), true, Some("100"));
        let tail = |last| keyset::ranges::unread_tail(&[first.clone(), last]);
        assert_eq!(
            tail(stored_range(1, Some("100"), None, true, Some("200"))),
            Some(Past("200".into()))
        );
        assert_eq!(
            tail(stored_range(1, Some("100"), None, true, None)),
            Some(Again)
        );
        assert_eq!(tail(stored_range(1, Some("100"), None, false, None)), None);
        assert_eq!(
            tail(stored_range(1, Some("100"), Some("200"), true, Some("200"))),
            None,
            "an incremental run stops at the ceiling it pinned"
        );
        assert_eq!(keyset::ranges::unread_tail(&[]), None);
        let open_first = stored_range(0, None, None, true, Some("9"));
        let bounded_last = stored_range(1, Some("9"), Some("20"), false, None);
        assert_eq!(
            keyset::ranges::unread_tail(&[open_first, bounded_last]),
            None
        );
    }

    #[test]
    fn a_parallel_keyset_part_names_its_range() {
        let part = |range: usize, page: usize| {
            format!(
                "orders_pk_w1_{}_pk_w{range}_{page}.parquet",
                crate::pipeline::summary::run_scoped_tag("r-1", "orders")
            )
        };
        assert_eq!(keyset::ranges::range_of_part(&part(0, 3)), Some(0));
        assert_eq!(keyset::ranges::range_of_part(&part(12, 0)), Some(12));
        let rotated = crate::pipeline::commit::part_indexed_name(&part(7, 2), 1, 3);
        assert_eq!(keyset::ranges::range_of_part(&rotated), Some(7));
        assert_eq!(keyset::ranges::range_of_part("orders_pk_w3_0"), Some(3));
        for not_one in [
            "orders_20260101T000000_chunk3_0123456789abcdef.parquet",
            "orders_r-1_pk_wx_0.parquet",
            "orders_r-1_pk_w3_x.parquet",
            "orders_r-1_pk_w_0.parquet",
            "orders.parquet",
        ] {
            assert_eq!(keyset::ranges::range_of_part(not_one), None, "{not_one}");
        }
    }

    /// A resumed full pass reads past its committed last range.
    #[test]
    fn a_resumed_full_pass_plans_what_its_committed_last_range_left_unread() {
        use crate::state::KeysetRangePart;
        let pairs = [
            (None, Some("100".to_string())),
            (Some("100".to_string()), None),
        ];
        let part = |name: &str| KeysetRangePart {
            file_name: name.into(),
            rows: 5,
            bytes: 50,
            content_fingerprint: String::new(),
            content_md5: String::new(),
        };
        let opened = |top: Option<&str>| {
            let st = StateStore::open_in_memory().unwrap();
            st.keyset_ranges()
                .persist_keyset_ranges("e", "p", "run", "id", &pairs)
                .unwrap();
            let low = [part("e_run_pk_w0_0.parquet")];
            st.keyset_ranges()
                .commit_keyset_range("run", "e", (0, Some("100")), &low, "parquet", None)
                .unwrap();
            let high = [part("e_run_pk_w1_0.parquet"), part("e_run_pk_w1_1.parquet")];
            st.keyset_ranges()
                .commit_keyset_range("run", "e", (1, top), &high, "parquet", None)
                .unwrap();
            st
        };
        let plan = |st: &StateStore| {
            let mut ranges = st
                .keyset_ranges()
                .load_keyset_ranges("e", "run", "id")
                .unwrap();
            keyset::ranges::plan_unread_tail(st, "e", "p", "run", "id", &mut ranges).unwrap();
            let stored = st
                .keyset_ranges()
                .load_keyset_ranges("e", "run", "id")
                .unwrap();
            let shape = |r: &crate::state::KeysetRangeRow| (r.range_index, r.lo.clone(), r.done);
            assert_eq!(
                ranges.iter().map(shape).collect::<Vec<_>>(),
                stored.iter().map(shape).collect::<Vec<_>>(),
                "the run reads what the state holds"
            );
            let logged = st.parts().list_files_for_run("run").unwrap();
            let logged: Vec<String> = logged.into_iter().map(|f| f.file_name).collect();
            (stored.iter().map(shape).collect::<Vec<_>>(), logged)
        };
        let own = |v: &str| Some(v.to_string());
        let all = [
            "e_run_pk_w0_0.parquet",
            "e_run_pk_w1_0.parquet",
            "e_run_pk_w1_1.parquet",
        ];

        let recorded = opened(Some("180"));
        let (ranges, logged) = plan(&recorded);
        assert_eq!(
            ranges,
            [
                (0, None, true),
                (1, own("100"), true),
                (2, own("180"), false)
            ]
        );
        assert_eq!(logged, all);

        let unrecorded = opened(None);
        let (ranges, logged) = plan(&unrecorded);
        assert_eq!(ranges, [(0, None, true), (1, own("100"), false)]);
        assert_eq!(
            logged,
            all[..1],
            "the range read again declares no part twice"
        );
        let (again, _) = plan(&unrecorded);
        assert_eq!(again, ranges, "a range left to read is no tail");
    }

    /// A finished range keeps its highest key; a range outside the plan is refused with a code.
    #[test]
    fn a_range_max_is_kept_at_its_range_and_refused_outside_the_plan() {
        let maxes = std::sync::Mutex::new(vec![None, None]);
        record_range_max(&maxes, 1, Some("k9".to_string())).unwrap();
        let err = record_range_max(&maxes, 2, None).unwrap_err();
        assert_eq!(
            crate::error::code_of(&err),
            Some(crate::error::codes::INTERNAL_RUN_INVARIANT)
        );
        assert_eq!(
            maxes.into_inner().unwrap(),
            vec![None, Some("k9".to_string())]
        );
    }

    #[test]
    fn highest_range_max_takes_the_top_populated_range() {
        let s = |x: &str| Some(x.to_string());
        assert_eq!(highest_range_max(vec![s("k1"), s("k2"), s("k3")]), s("k3"));
        assert_eq!(highest_range_max(vec![s("k1"), s("k2"), None]), s("k2"));
        assert_eq!(highest_range_max(vec![s("lo"), None, s("hi")]), s("hi"));
        assert_eq!(highest_range_max(vec![None, None]), None);
        assert_eq!(highest_range_max(vec![]), None);
    }

    #[test]
    fn lo_hi_pairs_projects_the_bounds() {
        let ranges = vec![
            (0usize, None, Some("k0500".to_string()), false),
            (
                1,
                Some("k0500".to_string()),
                Some("k1000".to_string()),
                false,
            ),
            (2, Some("k1000".to_string()), None, false),
        ];
        assert_eq!(
            lo_hi_pairs(&ranges),
            vec![
                (None, Some("k0500".to_string())),
                (Some("k0500".to_string()), Some("k1000".to_string())),
                (Some("k1000".to_string()), None),
            ]
        );
    }

    /// #161: the gap-free / overlap-free coverage property of the pure partitioning fold, asserted rather than trusted.
    #[test]
    fn partition_ranges_cover_the_key_space_without_gaps_or_overlap() {
        use proptest::prelude::*;
        proptest!(|(
            mut bounds in proptest::collection::vec("[0-9a-f]{1,8}", 0..12),
            floor in proptest::option::of("[0-9a-f]{1,8}"),
            ceil in proptest::option::of("[0-9a-f]{1,8}"),
        )| {
            bounds.sort();
            bounds.dedup();
            let ranges = partition_ranges(&bounds, floor.as_deref(), ceil.as_deref());
            prop_assert_eq!(ranges.len(), bounds.len() + 1);
            for (i, r) in ranges.iter().enumerate() {
                prop_assert_eq!(r.0, i, "dense range indices");
                prop_assert!(!r.3, "ranges start not-done");
            }
            prop_assert_eq!(ranges[0].1.as_deref(), floor.as_deref());
            for w in ranges.windows(2) {
                prop_assert_eq!(w[1].1.as_deref(), w[0].2.as_deref(), "no gap, no overlap");
            }
            prop_assert_eq!(ranges[ranges.len() - 1].2.as_deref(), ceil.as_deref());
        });
    }

    /// A composite key's sampled lead bounds become one-value tuples; a single key's stay bare values.
    #[test]
    fn a_composite_keys_ranges_are_bounded_by_lead_tuples() {
        let sampled = || {
            vec![
                (0, None, Some("b".to_string()), false),
                (1, Some("b".to_string()), None, false),
            ]
        };
        assert_eq!(
            lead_bounds(sampled(), &["kind".into()]),
            vec![
                (0, None, Some(r#"["b"]"#.to_string()), false),
                (1, Some(r#"["b"]"#.to_string()), None, false),
            ]
        );
        assert_eq!(lead_bounds(sampled(), &[]), sampled());
    }
}

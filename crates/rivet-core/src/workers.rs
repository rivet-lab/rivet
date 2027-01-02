//! Bounded work-stealing executor: one ordered result per item, a panic isolated to its item, one ceiling for every pool in rivet.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};

/// The hard ceiling on worker threads; each worker opens its own ledger connection.
pub const MAX_POOL: usize = 16;

/// Workers when the operator passes no `--pool`; a literal, so raising the ceiling does not raise the default.
pub(crate) const DEFAULT_POOL: usize = 16;

/// Worker threads to run `items` on: at least one, at most `items` and [`MAX_POOL`]; `None` is [`DEFAULT_POOL`].
pub fn effective_pool(requested: Option<usize>, items: usize) -> usize {
    let ceiling = items.clamp(1, MAX_POOL);
    requested.unwrap_or(DEFAULT_POOL).clamp(1, ceiling)
}

/// The next unclaimed item, or `None` once the queue is drained.
fn take_next<'a, T>(next: &AtomicUsize, items: &'a [T]) -> Option<(usize, &'a T)> {
    let i = next.fetch_add(1, Ordering::Relaxed);
    items.get(i).map(|item| (i, item))
}

/// Run `work` over every item on `workers` threads (`init` once per worker), one result per item in item order; a failure stops no other item. One worker is the calling thread itself: a new thread per call keeps memory of its own.
pub fn run_workers<T, W, R, E, I, F, P>(
    items: &[T],
    workers: usize,
    init: I,
    work: F,
    on_lost: P,
) -> Vec<Result<R, E>>
where
    T: Sync,
    R: Send,
    E: Send,
    I: Fn() -> Option<W> + Sync,
    F: Fn(&W, usize, &T) -> Result<R, E> + Sync,
    P: Fn(&T) -> E + Sync,
{
    let next = AtomicUsize::new(0);
    let done: Mutex<Vec<(usize, Result<R, E>)>> = Mutex::new(Vec::with_capacity(items.len()));
    let serve = || {
        #[expect(
            clippy::disallowed_methods,
            reason = "a panic in init retires this worker instead of discarding the results"
        )]
        let opened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(&init));
        let Ok(Some(resource)) = opened else {
            return;
        };
        while let Some((i, item)) = take_next(&next, items) {
            let run_item = || work(&resource, i, item);
            #[expect(
                clippy::disallowed_methods,
                reason = "a worker panic becomes a coded failure at this boundary"
            )]
            let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run_item));
            let outcome = caught.unwrap_or_else(|payload| {
                log::error!("worker item {i} panicked: {}", panic_text(&*payload));
                Err(on_lost(item))
            });
            done.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((i, outcome));
        }
    };
    if workers == 1 {
        serve();
    } else {
        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(serve);
            }
        });
    }
    let mut out = done.into_inner().unwrap_or_else(PoisonError::into_inner);
    let seen: std::collections::HashSet<usize> = out.iter().map(|(i, _)| *i).collect();
    for (i, item) in items.iter().enumerate() {
        if !seen.contains(&i) {
            out.push((i, Err(on_lost(item))));
        }
    }
    out.sort_by_key(|(i, _)| *i);
    out.into_iter().map(|(_, outcome)| outcome).collect()
}

/// The message a panic carried, for the log line that replaces the unwound stack.
pub(crate) fn panic_text(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

/// Waits for a helper thread whose result nobody needs; a panic in it is logged.
pub fn join_helper<T>(name: &str, thread: std::thread::JoinHandle<T>) {
    if let Err(payload) = thread.join() {
        log::warn!("the {name} thread panicked: {}", panic_text(&*payload));
    }
}

/// [`run_workers`] at the default width with no per-worker state: every item runs, a panic becomes that item's error.
pub fn run_each<T: Sync, R: Send>(
    items: &[T],
    f: impl Fn(&T) -> anyhow::Result<R> + Sync,
) -> Vec<anyhow::Result<R>> {
    run_workers(
        items,
        effective_pool(None, items.len()),
        || Some(()),
        |(), _, item| f(item),
        |_| {
            crate::error::coded(
                crate::error::codes::INTERNAL_RUN_INVARIANT,
                "a worker panicked while running this item",
            )
        },
    )
}

#[cfg(test)]
mod tests {
    use crate::workers::{
        DEFAULT_POOL, MAX_POOL, effective_pool, join_helper, panic_text, run_each, run_workers,
    };
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn a_helper_thread_that_panicked_is_named_in_the_log() {
        crate::test_stub::warn_log::install_warn_capture();
        let died = std::thread::spawn(|| std::panic::resume_unwind(Box::new("lost its screen")));
        join_helper("join-helper-test", died);
        join_helper("join-helper-quiet", std::thread::spawn(|| 7));
        assert_eq!(
            crate::test_stub::warn_log::captured_warnings_mentioning("join-helper-"),
            ["the join-helper-test thread panicked: lost its screen"]
        );
    }

    #[test]
    fn one_worker_is_the_calling_thread_and_more_are_not() {
        let here = std::thread::current().id();
        let ran_here = |workers| {
            let out = run_workers(
                &[1, 2, 3],
                workers,
                || Some(()),
                |(), _, _| Ok(std::thread::current().id() == here),
                |_| "lost",
            );
            out.into_iter().collect::<Result<Vec<_>, _>>().unwrap()
        };
        assert_eq!(ran_here(1), [true; 3]);
        assert_eq!(ran_here(2), [false; 3]);
    }

    /// An `init` that panics retires its worker without losing a result, and every item is still answered.
    #[test]
    fn a_worker_whose_init_declines_takes_nothing_and_the_others_drain_the_queue() {
        let items: Vec<usize> = (0..20).collect();
        let inits = AtomicUsize::new(0);
        let out = run_workers(
            &items,
            3,
            || (inits.fetch_add(1, Ordering::SeqCst) != 0).then_some(()),
            |(): &(), _, _| Ok::<(), String>(()),
            |item| format!("item {item} unanswered"),
        );
        assert_eq!(out.len(), items.len());
        assert!(
            out.iter().all(Result::is_ok),
            "the declined worker must not answer for any item: {out:?}"
        );
    }

    #[test]
    fn an_init_that_panics_loses_no_result_and_leaves_no_item_unanswered() {
        let items: Vec<usize> = (0..5).collect();

        let out = run_workers(
            &items,
            3,
            || panic!("init blew up"),
            |(): &(), _, _| Ok::<(), String>(()),
            |item| format!("item {item} unanswered"),
        );
        assert_eq!(
            out.len(),
            items.len(),
            "a dead init must not shorten the result vector — a missing entry folds \
             as a table that quietly succeeded"
        );
        assert!(
            out.iter().all(|r| r.is_err()),
            "an item no worker could reach is a FAILURE, not a silent success"
        );

        let inits = AtomicUsize::new(0);
        let out = run_workers(
            &items,
            3,
            || {
                assert!(
                    inits.fetch_add(1, Ordering::SeqCst) != 0,
                    "the first init blew up"
                );
                Some(())
            },
            |(): &(), _, _| Ok::<(), String>(()),
            |item| format!("item {item} unanswered"),
        );
        assert_eq!(
            out.len(),
            items.len(),
            "one dead worker, still one answer each"
        );
        assert!(
            out.iter().all(|r| r.is_ok()),
            "the survivors take the retired worker's share, so nothing is refused"
        );
    }

    /// No requested size is [`DEFAULT_POOL`]; a request is clamped to [1, items].
    #[test]
    fn effective_pool_clamps_to_at_least_one_and_at_most_the_work() {
        assert_eq!(
            effective_pool(None, 100),
            DEFAULT_POOL,
            "with work to spare, no flag means the default pool"
        );
        assert_eq!(
            effective_pool(None, 9),
            9,
            "the default is still capped by the work available"
        );
        assert_eq!(
            effective_pool(Some(1), 9),
            1,
            "`--pool 1` is the way back to the sequential pass, as the help promises"
        );
        assert_eq!(
            effective_pool(Some(0), 9),
            1,
            "zero workers would run nothing"
        );
        assert_eq!(effective_pool(Some(4), 9), 4);
        assert_eq!(
            effective_pool(Some(500), 1000),
            MAX_POOL,
            "the ceiling stops a request the warehouse quota cannot serve"
        );
        assert_eq!(
            effective_pool(Some(500), 8),
            8,
            "with fewer tables than the ceiling, the table count still wins"
        );
        assert_eq!(
            effective_pool(Some(99), 3),
            3,
            "never more workers than tables"
        );
        assert_eq!(
            effective_pool(Some(4), 0),
            1,
            "an empty config still resolves"
        );
    }

    /// Every item runs exactly once at any pool size.
    #[test]
    fn every_item_runs_exactly_once_at_any_pool_size() {
        for workers in [1usize, 2, 3, 8] {
            let items: Vec<usize> = (0..7).collect();
            let seen: Mutex<Vec<usize>> = Mutex::new(Vec::new());
            let out = run_workers(
                &items,
                effective_pool(Some(workers), items.len()),
                || Some(()),
                |(), i, item| {
                    assert_eq!(i, *item, "the index must address its own item");
                    seen.lock().unwrap().push(i);
                    Ok::<(), String>(())
                },
                |item| format!("item {item} panicked"),
            );
            let mut seen = seen.into_inner().unwrap();
            seen.sort_unstable();
            assert_eq!(
                seen,
                (0..7).collect::<Vec<_>>(),
                "pool of {workers}: every item runs exactly once"
            );
            assert_eq!(out.len(), 7, "pool of {workers}: one result per item");
        }
    }

    /// A failing item does not abandon the ones queued behind it.
    #[test]
    fn a_failing_item_does_not_abandon_the_others() {
        let items: Vec<usize> = (0..6).collect();
        let ran: Mutex<Vec<usize>> = Mutex::new(Vec::new());
        let out = run_workers(
            &items,
            2,
            || Some(()),
            |(), i, _| {
                ran.lock().unwrap().push(i);
                if i % 2 == 0 {
                    Err(format!("item {i} failed"))
                } else {
                    Ok(())
                }
            },
            |item| format!("item {item} panicked"),
        );

        let mut ran = ran.into_inner().unwrap();
        ran.sort_unstable();
        assert_eq!(
            ran,
            (0..6).collect::<Vec<_>>(),
            "three failures must not stop the other three from running"
        );
        let failed: Vec<usize> = out
            .iter()
            .enumerate()
            .filter_map(|(i, r)| r.as_ref().err().map(|_| i))
            .collect();
        assert_eq!(
            failed,
            vec![0, 2, 4],
            "every failure is reported, against its own item"
        );
        assert_eq!(out[0].as_ref().unwrap_err(), "item 0 failed");
    }

    /// Results are ordered by item, not by completion.
    #[test]
    fn results_come_back_in_item_order_whatever_the_completion_order() {
        let items: Vec<usize> = vec![0, 1];
        let one_is_done = std::sync::atomic::AtomicBool::new(false);
        let out = run_workers(
            &items,
            2,
            || Some(()),
            |(), i, _| {
                if i == 1 {
                    one_is_done.store(true, Ordering::Release);
                } else {
                    while !one_is_done.load(Ordering::Acquire) {
                        std::hint::spin_loop();
                    }
                }
                Err::<(), String>(format!("from item {i}"))
            },
            |item| format!("item {item} panicked"),
        );
        assert_eq!(out[0].as_ref().unwrap_err(), "from item 0");
        assert_eq!(out[1].as_ref().unwrap_err(), "from item 1");
    }

    /// One worker (`--pool 1`) runs the items in order.
    #[test]
    fn a_single_worker_runs_in_item_order() {
        let items: Vec<usize> = (0..5).collect();
        let order: Mutex<Vec<usize>> = Mutex::new(Vec::new());
        run_workers(
            &items,
            effective_pool(Some(1), items.len()),
            || Some(()),
            |(), i, _| {
                order.lock().unwrap().push(i);
                Ok::<(), String>(())
            },
            |item| format!("item {item} panicked"),
        );
        assert_eq!(
            order.into_inner().unwrap(),
            (0..5).collect::<Vec<_>>(),
            "`--pool 1` must keep running tables one after another — the doc above \
             says why this asks for the single worker EXPLICITLY, and this message \
             said \"the default pool\" until the same pass that fixed the doc"
        );
    }

    /// `init` runs once per worker, not once per item.
    #[test]
    fn init_runs_once_per_worker_not_once_per_item() {
        let items: Vec<usize> = (0..20).collect();
        let inits = AtomicUsize::new(0);
        run_workers(
            &items,
            3,
            || {
                inits.fetch_add(1, Ordering::Relaxed);
                Some(())
            },
            |(), _, _| Ok::<(), String>(()),
            |item| format!("item {item} panicked"),
        );
        assert_eq!(
            inits.load(Ordering::Relaxed),
            3,
            "twenty tables on three workers must open three resources, not twenty"
        );
    }

    /// An empty config runs nothing and reports nothing.
    #[test]
    fn no_items_is_not_an_error() {
        let items: Vec<usize> = Vec::new();
        let out = run_workers(
            &items,
            effective_pool(Some(4), items.len()),
            || Some(()),
            |(), _, _| Ok::<(), String>(()),
            |item| format!("item {item} panicked"),
        );
        assert!(out.is_empty());
    }

    /// A panic in one item does not discard what the others already did.
    #[test]
    fn a_panicking_item_is_recorded_and_the_others_still_report() {
        let items: Vec<usize> = (0..6).collect();
        let ran: Mutex<Vec<usize>> = Mutex::new(Vec::new());

        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let out = run_workers(
            &items,
            2,
            || Some(()),
            |(), i, _| {
                assert!(i != 3, "boom in item 3");
                ran.lock().unwrap().push(i);
                Ok::<(), String>(())
            },
            |item| format!("item {item} panicked"),
        );
        std::panic::set_hook(prev);

        let mut ran = ran.into_inner().unwrap();
        ran.sort_unstable();
        assert_eq!(
            ran,
            vec![0, 1, 2, 4, 5],
            "every other item must still have run"
        );
        assert_eq!(
            out.len(),
            6,
            "one result per item, the panicking one included"
        );
        assert_eq!(
            out[3].as_ref().unwrap_err(),
            "item 3 panicked",
            "the panicking item is reported as ITS OWN failure, in its own slot"
        );
        assert!(
            out[0].is_ok() && out[5].is_ok(),
            "the others' results are untouched"
        );
    }

    /// The panic's own message reaches the log line, whatever the payload's string type.
    #[test]
    fn panic_text_reads_str_and_string_payloads() {
        let static_boom = || panic!("static boom");
        #[expect(
            clippy::disallowed_methods,
            reason = "the test catches the panic it provokes"
        )]
        let from_str = std::panic::catch_unwind(static_boom);
        assert_eq!(panic_text(&*from_str.unwrap_err()), "static boom");
        let formatted_boom = || panic!("{} boom", "formatted");
        #[expect(
            clippy::disallowed_methods,
            reason = "the test catches the panic it provokes"
        )]
        let from_string = std::panic::catch_unwind(formatted_boom);
        assert_eq!(panic_text(&*from_string.unwrap_err()), "formatted boom");
        let byte_boom = || std::panic::panic_any(7_u8);
        #[expect(
            clippy::disallowed_methods,
            reason = "the test catches the panic it provokes"
        )]
        let other = std::panic::catch_unwind(byte_boom);
        assert_eq!(panic_text(&*other.unwrap_err()), "non-string panic payload");
    }

    /// `run_each` overlaps its items: the first can only finish once the second has started, and a failure stays in its own slot.
    #[test]
    fn run_each_overlaps_items_and_keeps_each_outcome_in_its_slot() {
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let (tx, rx) = (Mutex::new(tx), Mutex::new(rx));
        let out = run_each(&[0, 1], |&i| {
            if i == 0 {
                rx.lock()
                    .unwrap()
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .map_err(|_timed_out| {
                        test_anyhow!("item 1 never ran while item 0 was in flight")
                    })
            } else {
                tx.lock().unwrap().send(()).map_err(anyhow::Error::uncoded)
            }
        });
        assert!(
            out.iter().all(Result::is_ok),
            "two items must be in flight at once"
        );

        let out = run_each(&[1, 2, 3], |&i| {
            test_ensure!(i != 2, "item {i} refused");
            Ok(i)
        });
        assert_eq!(
            out.len(),
            3,
            "every item runs, the failure does not stop the rest"
        );
        assert_eq!(out[0].as_ref().unwrap(), &1);
        assert!(
            out[1]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("item 2 refused")
        );
        assert_eq!(out[2].as_ref().unwrap(), &3);
    }
}

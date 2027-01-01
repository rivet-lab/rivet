//! Wall-clock ceilings and process measurements of unit tests, widened when the binary runs under coverage instrumentation.

use std::time::Duration;

const INSTRUMENTED_FACTOR: u32 = 8;

/// Bytes of the small input of a linearity test; the large one is `SCALE` times this.
pub const SMALL: usize = 1 << 15;

/// How many times the large input of a linearity test is longer than the small one.
pub const SCALE: usize = 8;

const LINEAR_SLACK: f64 = 2.5;
const RUNS: usize = 5;
const COST_FLOOR: Duration = Duration::from_millis(1);
const HANG_GUARD: Duration = Duration::from_secs(300);

/// `ceiling` widened by the instrumentation factor when `instrumented`.
fn scaled(ceiling: Duration, instrumented: bool) -> Duration {
    if instrumented {
        ceiling * INSTRUMENTED_FACTOR
    } else {
        ceiling
    }
}

/// An upper wall-clock bound for a test: as written, or widened under `cargo llvm-cov`.
pub fn ceiling(ceiling: Duration) -> Duration {
    scaled(ceiling, cfg!(coverage))
}

/// CPU time this thread has used: descheduled time under host load is not counted.
fn thread_cpu() -> Duration {
    let at = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    Duration::new(
        u64::try_from(at.tv_sec).unwrap_or_else(|e| test_panic!("{e:?}")),
        u32::try_from(at.tv_nsec).unwrap_or_else(|e| test_panic!("{e:?}")),
    )
}

/// The largest resident size of this process any call has read from `ps`; it only rises, like a peak, but a spike between two calls is not seen.
pub fn rss_bytes() -> u64 {
    static LARGEST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let now = resident_now();
    LARGEST
        .fetch_max(now, std::sync::atomic::Ordering::Relaxed)
        .max(now)
}

/// Resident bytes of this process now, read from `ps`.
fn resident_now() -> u64 {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .unwrap_or_else(|e| test_panic!("ps must run to measure resident memory: {e:?}"));
    let kib: u64 = String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .unwrap_or_else(|e| test_panic!("ps prints this process's resident KiB: {e:?}"));
    kib * 1024
}

/// The most CPU time a large run may use for a small run's cost: `SCALE` times, with `LINEAR_SLACK`, never under the floor.
fn linear_allowance(small: Duration) -> Duration {
    small
        .max(COST_FLOOR)
        .mul_f64(crate::test_num::f64_of(SCALE) * LINEAR_SLACK)
}

/// What `run` returned on `input` and the thread CPU time it took.
fn costed<I, R>(run: &impl Fn(&I) -> R, input: &I) -> (Duration, R) {
    let before = thread_cpu();
    let out = run(input);
    (thread_cpu().abs_diff(before), out)
}

/// `work` on its own thread; a hang or a panic fails the test, and a hang is never the verdict of a cost.
pub(crate) fn hang_guard<T: Send + 'static>(
    label: &str,
    work: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (done, result) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        crate::error::best_effort("handing over a late result", done.send(work()));
    });
    result
        .recv_timeout(HANG_GUARD)
        .unwrap_or_else(|why| test_panic!("{label}: no answer, {why}"))
}

/// The CPU cost of `run` over `small` (the median of `RUNS`) and over `large` (the fastest of up to `RUNS`), with the output of each.
fn cost_of_both<I: Send + 'static, R: Send + 'static>(
    label: &str,
    small: I,
    large: I,
    run: impl Fn(&I) -> R + Send + 'static,
) -> ((Duration, R), (Duration, R)) {
    hang_guard(label, move || {
        let mut small_runs: Vec<_> = (0..RUNS).map(|_| costed(&run, &small)).collect();
        small_runs.sort_by_key(|(cost, _)| *cost);
        let small_median = small_runs.swap_remove(RUNS / 2);
        let allowed = linear_allowance(small_median.0);
        let mut best: Option<(Duration, R)> = None;
        for _ in 0..RUNS {
            let ran = costed(&run, &large);
            let within = ran.0 <= allowed;
            if best.as_ref().is_none_or(|(kept, _)| ran.0 < *kept) {
                best = Some(ran);
            }
            if within {
                break;
            }
        }
        (
            small_median,
            best.unwrap_or_else(|| test_panic!("a large run")),
        )
    })
}

/// Reads `small` and `large` (`SCALE` times longer) through `run` and fails unless the CPU cost grew about `SCALE` times; returns both outputs.
pub fn linear_cost<I: Send + 'static, R: Send + 'static>(
    label: &str,
    small: I,
    large: I,
    run: impl Fn(&I) -> R + Send + 'static,
) -> (R, R) {
    let ((small_cost, small_out), (large_cost, large_out)) = cost_of_both(label, small, large, run);
    assert!(
        large_cost <= linear_allowance(small_cost),
        "NOT LINEAR: {label}: {small_cost:?} of CPU on the small input, {large_cost:?} on one {SCALE} times larger"
    );
    (small_out, large_out)
}

#[cfg(test)]
mod tests {
    use crate::test_budget::{
        COST_FLOOR, INSTRUMENTED_FACTOR, SCALE, ceiling, cost_of_both, linear_allowance, scaled,
    };
    use std::time::Duration;

    /// A cost grown `SCALE` times passes the allowance, one grown `SCALE` squared times does not, and a zero cost is held to the floor.
    #[test]
    fn the_allowance_passes_a_linear_cost_and_refuses_a_quadratic_one() {
        let small = Duration::from_millis(10);
        let scale = u32::try_from(SCALE).unwrap();
        assert!(small * scale * 2 <= linear_allowance(small));
        assert!(small * scale * scale > linear_allowance(small));
        assert!(linear_allowance(Duration::ZERO) >= COST_FLOOR * scale);
    }

    /// The measured costs of a quadratic reading overrun the allowance and those of a linear one do not.
    #[test]
    fn the_cost_of_a_quadratic_reading_overruns_the_allowance_and_a_linear_one_does_not() {
        let spin = |n: usize| {
            (0..n).fold(0u64, |a, i| {
                std::hint::black_box(a + u64::try_from(i).unwrap())
            })
        };
        let quadratic = move |n: &usize| spin(*n * *n / 64);
        let linear = move |n: &usize| spin(*n * 64);
        let (n, m) = (1usize << 13, (1usize << 13) * SCALE);
        let ((small, _), (large, _)) = cost_of_both("linear", n, m, linear);
        assert!(large <= linear_allowance(small), "{small:?} {large:?}");
        let ((small, _), (large, _)) = cost_of_both("quadratic", n, m, quadratic);
        assert!(large > linear_allowance(small), "{small:?} {large:?}");
    }

    #[test]
    fn a_ceiling_is_widened_only_under_instrumentation() {
        let five = Duration::from_secs(5);
        assert_eq!(scaled(five, false), five);
        assert_eq!(scaled(five, true), five * INSTRUMENTED_FACTOR);
    }

    #[test]
    fn the_ceiling_is_widened_exactly_when_the_build_is_instrumented() {
        let five = Duration::from_secs(5);
        let want = if cfg!(coverage) {
            five * INSTRUMENTED_FACTOR
        } else {
            five
        };
        assert_eq!(ceiling(five), want);
    }
}

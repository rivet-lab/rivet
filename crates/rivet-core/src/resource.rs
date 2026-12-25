use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

/// Background thread that polls RSS while an export runs, so `peak_rss_mb` holds in-process highs.
pub struct RssPeakSampler {
    peak: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl RssPeakSampler {
    /// Spawns a sampler every `interval_ms`; `seed_mb` is folded into the peak.
    pub fn start(seed_mb: usize, interval_ms: u64) -> Self {
        let peak = Arc::new(AtomicUsize::new(seed_mb));
        let stop = Arc::new(AtomicBool::new(false));
        let peak_c = Arc::clone(&peak);
        let stop_c = Arc::clone(&stop);
        #[expect(clippy::expect_used)]
        let handle = std::thread::Builder::new()
            .name("rivet-rss-peak".into())
            .spawn(move || {
                while !stop_c.load(Ordering::Relaxed) {
                    let r = get_rss_mb();
                    peak_c.fetch_max(r, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(interval_ms));
                }
                let r = get_rss_mb();
                peak_c.fetch_max(r, Ordering::Relaxed);
            })
            .expect("spawn rss peak sampler");
        Self {
            peak,
            stop,
            handle: Some(handle),
        }
    }

    /// Stops sampling and returns the highest RSS (MB) seen, including a final read.
    pub fn stop(mut self) -> usize {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let last = get_rss_mb();
        self.peak.load(Ordering::Relaxed).max(last)
    }
}

/// Returns the current process RSS in megabytes, or 0 if unavailable.
pub fn get_rss_mb() -> usize {
    #[cfg(target_os = "macos")]
    {
        macos_rss_mb()
    }
    #[cfg(target_os = "linux")]
    {
        linux_rss_mb()
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        0
    }
}

#[cfg(target_os = "macos")]
#[expect(unsafe_code, reason = "task_info has no safe spelling")]
fn macos_rss_mb() -> usize {
    use std::mem;
    // SAFETY: `task_info` is a stable macOS kernel API.  We zero-initialise the
    // struct, pass the correct `count` (struct size / natural_t), and check the
    // return code before reading the result.  No aliasing or lifetime issues.
    unsafe {
        let mut info: libc::mach_task_basic_info_data_t = mem::zeroed();
        #[expect(clippy::as_conversions)]
        let mut count = (mem::size_of::<libc::mach_task_basic_info_data_t>()
            / mem::size_of::<libc::natural_t>())
            as libc::mach_msg_type_number_t;
        #[expect(clippy::as_conversions)]
        let kr = libc::task_info(
            mach2::traps::mach_task_self(),
            libc::MACH_TASK_BASIC_INFO,
            &mut info as *mut _ as libc::task_info_t,
            &mut count,
        );
        #[expect(clippy::as_conversions)]
        if kr == libc::KERN_SUCCESS {
            (info.resident_size as usize) / (1024 * 1024)
        } else {
            0
        }
    }
}

#[cfg(target_os = "linux")]
fn linux_rss_mb() -> usize {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| s.split_whitespace().nth(1)?.parse::<usize>().ok())
        .map(|pages| pages.saturating_mul(4096) / (1024 * 1024))
        .unwrap_or(0)
}

pub fn check_memory(threshold_mb: usize) -> bool {
    if threshold_mb == 0 {
        return true;
    }
    let rss = get_rss_mb();
    if rss > threshold_mb {
        log::warn!("RSS {}MB exceeds threshold {}MB", rss, threshold_mb);
        return false;
    }
    true
}

/// Counting semaphore on `Mutex + Condvar`: blocked acquirers park, and the ceiling is resizable at runtime.
pub struct Semaphore {
    state: std::sync::Mutex<SemState>,
    cond: std::sync::Condvar,
}

struct SemState {
    /// Permits currently held by live acquirers.
    count: usize,
    /// Permit ceiling. Mutable via `resize`.
    max: usize,
}

impl Semaphore {
    pub fn new(max: usize) -> Self {
        Self {
            state: std::sync::Mutex::new(SemState { count: 0, max }),
            cond: std::sync::Condvar::new(),
        }
    }

    /// Block until a permit is available, then take one.
    pub fn acquire(&self) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while st.count >= st.max {
            st = self
                .cond
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        st.count = st.count.saturating_add(1);
    }

    /// Whether a permit is held besides the caller's own.
    pub fn another_is_held(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .count
            > 1
    }

    /// Return a permit and wake one blocked acquirer (if any).
    pub fn release(&self) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        debug_assert!(st.count > 0, "release without matching acquire");
        st.count = st.count.saturating_sub(1);
        self.cond.notify_one();
    }

    /// Change the permit ceiling at runtime (`new_max >= 1`): raising wakes parked acquirers, lowering lets in-flight permits finish.
    pub fn resize(&self, new_max: usize) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let raised = new_max > st.max;
        st.max = new_max;
        if raised {
            self.cond.notify_all();
        }
    }

    /// The current permit ceiling. Test-only observability accessor.
    #[cfg(test)]
    pub fn current_max(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .max
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_memory_zero_threshold_always_passes() {
        assert!(check_memory(0));
    }

    #[test]
    fn check_memory_huge_threshold_passes() {
        assert!(check_memory(1_024 * 1_024));
    }

    #[test]
    fn rss_peak_sampler_stop_returns_value() {
        let sampler = RssPeakSampler::start(0, 50);
        let _peak = sampler.stop();
    }

    #[test]
    fn rss_peak_sampler_seed_is_lower_bound() {
        let high_seed = 9999;
        let sampler = RssPeakSampler::start(high_seed, 50);
        let peak = sampler.stop();
        assert!(peak >= high_seed);
    }

    #[test]
    fn semaphore_admits_up_to_max_without_blocking() {
        let sem = Semaphore::new(3);
        sem.acquire();
        sem.acquire();
        sem.acquire();
        sem.release();
        sem.release();
        sem.release();
    }

    /// How long a test waits for a parked acquirer to be woken.
    const WAKE_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

    /// A worker parked in `acquire()`: it signals once admitted, then returns its permit.
    fn park_acquirer(sem: &std::sync::Arc<Semaphore>) -> std::sync::mpsc::Receiver<()> {
        let (tx, rx) = std::sync::mpsc::channel();
        let sem = std::sync::Arc::clone(sem);
        std::thread::spawn(move || {
            sem.acquire();
            let _ = tx.send(());
            sem.release();
        });
        rx
    }

    /// Waits for the parked acquirer, so a lost wake-up fails the test instead of hanging it.
    fn admitted(woke: &std::sync::mpsc::Receiver<()>, why: &str) {
        woke.recv_timeout(WAKE_WAIT)
            .unwrap_or_else(|_| panic!("{why}: not woken in {WAKE_WAIT:?}"));
    }

    #[test]
    fn semaphore_blocks_fourth_until_release() {
        use std::sync::Arc;

        let sem = Arc::new(Semaphore::new(2));
        sem.acquire();
        sem.acquire();

        let woke = park_acquirer(&sem);

        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            woke.try_recv().is_err(),
            "worker must be blocked while 2/2 permits are taken"
        );

        sem.release();
        admitted(&woke, "worker should have entered after release");
        sem.release();
    }

    #[test]
    fn semaphore_tells_a_holder_whether_it_is_alone() {
        let sem = Semaphore::new(3);
        assert!(!sem.another_is_held(), "nothing is held");
        sem.acquire();
        assert!(!sem.another_is_held(), "the caller's own permit");
        sem.acquire();
        assert!(sem.another_is_held(), "two permits are held");
        sem.acquire();
        assert!(sem.another_is_held(), "three permits are held");
        sem.release();
        sem.release();
        assert!(!sem.another_is_held(), "one permit is left");
    }

    #[test]
    fn semaphore_current_max_reports_resize() {
        let sem = Semaphore::new(2);
        assert_eq!(sem.current_max(), 2);
        sem.resize(5);
        assert_eq!(sem.current_max(), 5);
        sem.resize(1);
        assert_eq!(sem.current_max(), 1);
    }

    #[test]
    fn semaphore_resize_up_wakes_parked_acquirer() {
        use std::sync::Arc;

        let sem = Arc::new(Semaphore::new(1));
        sem.acquire();

        let woke = park_acquirer(&sem);

        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            woke.try_recv().is_err(),
            "worker must be parked while 1/1 permits are taken"
        );

        sem.resize(2);
        admitted(&woke, "raising the ceiling should admit the parked worker");
        sem.release();
    }

    #[test]
    fn semaphore_resize_down_blocks_new_acquire_until_count_drops() {
        use std::sync::Arc;

        let sem = Arc::new(Semaphore::new(2));
        sem.acquire();
        sem.acquire();
        sem.resize(1);

        sem.release();

        let woke = park_acquirer(&sem);

        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            woke.try_recv().is_err(),
            "count(1) >= new max(1): acquirer must block after shrink"
        );

        sem.release();
        admitted(
            &woke,
            "acquirer should proceed once count falls below the new ceiling",
        );
    }
}

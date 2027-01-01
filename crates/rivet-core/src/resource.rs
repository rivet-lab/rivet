use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

/// Background thread that polls RSS while an export runs, so `peak_rss_mb` holds in-process highs.
pub struct RssPeakSampler {
    peak: Arc<AtomicUsize>,
    /// Dropped to end the sampler at once; nothing is ever sent.
    running: Option<mpsc::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl RssPeakSampler {
    /// Spawns a sampler every `interval_ms`; `seed_mb` is folded into the peak.
    pub fn start(seed_mb: usize, interval_ms: u64) -> Self {
        let peak = Arc::new(AtomicUsize::new(seed_mb));
        let (running, ended) = mpsc::channel::<()>();
        let peak_c = Arc::clone(&peak);
        let handle = std::thread::Builder::new()
            .name("rivet-rss-peak".into())
            .spawn(move || {
                let interval = Duration::from_millis(interval_ms);
                let sample = || peak_c.fetch_max(get_rss_mb(), Ordering::Relaxed);
                sample();
                while let Err(mpsc::RecvTimeoutError::Timeout) = ended.recv_timeout(interval) {
                    sample();
                }
            })
            .map_err(|e| {
                log::warn!("the memory sampler did not start ({e}): the reported peak misses the highs inside the run");
            })
            .ok();
        Self {
            peak,
            running: Some(running),
            handle,
        }
    }

    /// Stops sampling and returns the highest RSS (MB) seen, including a final read.
    pub fn stop(mut self) -> usize {
        drop(self.running.take());
        if let Some(h) = self.handle.take() {
            crate::workers::join_helper("memory sampler", h);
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
        let mut count: libc::mach_msg_type_number_t = crate::scalar::to_u32(
            mem::size_of::<libc::mach_task_basic_info_data_t>() / mem::size_of::<libc::natural_t>(),
        );
        let kr = libc::task_info(
            mach2::traps::mach_task_self(),
            libc::MACH_TASK_BASIC_INFO,
            (&raw mut info).cast(),
            &raw mut count,
        );
        if kr == libc::KERN_SUCCESS {
            crate::scalar::to_usize(info.resident_size) / (1024 * 1024)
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
        .map(|pages| pages * 4096 / (1024 * 1024))
        .unwrap_or(0)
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
        st.count += 1;
    }

    /// Return a permit and wake one blocked acquirer (if any).
    pub fn release(&self) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        debug_assert!(st.count > 0, "release without matching acquire");
        st.count -= 1;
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
    use crate::resource::{RssPeakSampler, Semaphore};

    #[test]
    fn rss_peak_sampler_seed_is_lower_bound() {
        let high_seed = 9999;
        let sampler = RssPeakSampler::start(high_seed, 50);
        let peak = sampler.stop();
        assert!(peak >= high_seed);
    }

    /// Stopping wakes a sampler in the middle of its pause instead of waiting the pause out.
    #[test]
    fn a_stopped_sampler_does_not_wait_out_its_interval() {
        let asked = std::time::Instant::now();
        let sampler = RssPeakSampler::start(1, 60_000);
        std::thread::sleep(std::time::Duration::from_millis(50));
        sampler.stop();
        assert!(asked.elapsed() < std::time::Duration::from_secs(20));
    }

    #[test]
    fn semaphore_admits_up_to_max_without_blocking() {
        let sem = Semaphore::new(3);
        sem.acquire();
        sem.acquire();
        sem.acquire();
        assert_eq!(sem.state.lock().unwrap().count, 3);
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

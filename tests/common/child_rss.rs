//! Peak resident memory of the direct children of this test process, sampled from `ps`.

use std::process::Command;
use std::sync::Once;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

const SAMPLE_EVERY: Duration = Duration::from_millis(40);

static PEAK: AtomicU64 = AtomicU64::new(0);
static SAMPLER_FAILED: AtomicBool = AtomicBool::new(false);
static STARTED: Once = Once::new();

/// The resident bytes of the largest direct child of this process in one `ps` listing; `None` when `ps` did not run.
fn largest_child_now() -> Option<u64> {
    let out = Command::new("ps")
        .args(["-A", "-o", "ppid=,rss="])
        .output()
        .ok()
        .filter(|o| o.status.success())?;
    Some(largest_child_in(
        &String::from_utf8_lossy(&out.stdout),
        std::process::id(),
    ))
}

/// The resident bytes of the largest row whose parent is `parent` in a `ps -o ppid=,rss=` listing (KiB), or 0 when it has no child.
pub fn largest_child_in(listing: &str, parent: u32) -> u64 {
    let kib = listing
        .lines()
        .filter_map(|l| {
            let mut cols = l.split_whitespace();
            let ppid: u32 = cols.next()?.parse().ok()?;
            let rss: u64 = cols.next()?.parse().ok()?;
            (ppid == parent).then_some(rss)
        })
        .max()
        .unwrap_or(0);
    kib * 1024
}

/// The high-water mark of resident bytes any direct child of this process held at a sample; the first call starts the sampler and panics when `ps` does not run.
pub fn peak_child_rss_bytes() -> u64 {
    STARTED.call_once(|| {
        let first =
            largest_child_now().expect("ps -A -o ppid=,rss= must run to measure child memory");
        PEAK.fetch_max(first, Ordering::Relaxed);
        std::thread::spawn(|| {
            loop {
                match largest_child_now() {
                    Some(now) => {
                        PEAK.fetch_max(now, Ordering::Relaxed);
                    }
                    None => SAMPLER_FAILED.store(true, Ordering::Relaxed),
                }
                std::thread::sleep(SAMPLE_EVERY);
            }
        });
    });
    assert!(
        !SAMPLER_FAILED.load(Ordering::Relaxed),
        "the child-memory sampler lost `ps`: its peak would read low"
    );
    PEAK.load(Ordering::Relaxed)
}

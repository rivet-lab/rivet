//! Writers of one SQLite state file in this process take turns at its write lock, first come first served.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// How long a writer waits for its turn before it goes on to SQLite's busy wait: the busy timeout.
#[cfg(not(test))]
#[expect(clippy::as_conversions)]
pub(super) const PATIENCE: Duration = Duration::from_millis(super::SQLITE_BUSY_TIMEOUT_MS as u64);
/// Fifty milliseconds in the unit tests, so a turn that is never handed back costs each write a moment there instead of the busy timeout.
#[cfg(test)]
pub(super) const PATIENCE: Duration = Duration::from_millis(50);

/// One file's queue: the waiting tickets in order, whether a turn is taken, and how many writers that ran out of patience are in SQLite's busy wait ahead of every other.
#[derive(Default)]
struct Queue {
    waiting: VecDeque<u64>,
    taken: bool,
    overdue: usize,
    next: u64,
}

#[derive(Default)]
struct Turns {
    queue: Mutex<Queue>,
    freed: Condvar,
}

/// A turn at one file's write lock, or the place of a writer that ran out of patience (`overdue`).
pub(super) struct Turn {
    turns: Arc<Turns>,
    overdue: bool,
}

impl Drop for Turn {
    fn drop(&mut self) {
        let mut q = self.turns.queue.lock().unwrap_or_else(|p| p.into_inner());
        match self.overdue {
            true => q.overdue = q.overdue.saturating_sub(1),
            false => q.taken = false,
        }
        drop(q);
        self.turns.freed.notify_all();
    }
}

/// The queue of the file at `db`, one per file per process (the path canonicalized when it exists).
fn turns_of(db: &Path) -> Arc<Turns> {
    static ALL: OnceLock<Mutex<HashMap<PathBuf, Arc<Turns>>>> = OnceLock::new();
    let key = std::fs::canonicalize(db).unwrap_or_else(|_| db.to_path_buf());
    ALL.get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .entry(key)
        .or_default()
        .clone()
}

/// Wait for this process's turn at `db`'s write lock, at most `patience`.
pub(super) fn take(db: &Path, patience: Duration) -> Option<Turn> {
    if seeded!(
        "sqlite-writer-starved-by-a-sibling",
        db.as_os_str() == ":memory:" || !db.as_os_str().is_empty(),
        db.as_os_str() == ":memory:"
    ) {
        return None;
    }
    let turns = turns_of(db);
    let deadline = Instant::now().checked_add(patience);
    let mut q = turns.queue.lock().unwrap_or_else(|p| p.into_inner());
    let me = q.next;
    q.next = q.next.saturating_add(1);
    q.waiting.push_back(me);
    loop {
        if !q.taken && q.overdue == 0 && q.waiting.front() == Some(&me) {
            q.waiting.pop_front();
            q.taken = true;
            drop(q);
            return Some(Turn {
                turns,
                overdue: false,
            });
        }
        let left = deadline.map_or(patience, |d| d.saturating_duration_since(Instant::now()));
        if left.is_zero() {
            q.waiting.retain(|t| *t != me);
            let place = seeded!(
                "sqlite-second-overdue-writer-has-no-place",
                q.overdue == 0,
                true
            ) && seeded!("sqlite-overdue-writer-loses-its-place", false, true);
            q.overdue = q.overdue.saturating_add(usize::from(place));
            drop(q);
            turns.freed.notify_all();
            return place.then_some(Turn {
                turns,
                overdue: true,
            });
        }
        q = turns
            .freed
            .wait_timeout(q, left)
            .unwrap_or_else(|p| p.into_inner())
            .0;
    }
}

/// Tickets issued so far and writers now holding an overdue place at `db` (tests only).
#[cfg(test)]
pub(super) fn counts(db: &Path) -> (u64, usize) {
    let turns = turns_of(db);
    let q = turns.queue.lock().unwrap_or_else(|p| p.into_inner());
    (q.next, q.overdue)
}

#[cfg(test)]
mod tests {
    use super::{take, turns_of};
    use std::time::Duration;

    #[test]
    fn turns_are_served_in_the_order_they_were_asked_and_a_late_one_gives_up() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("state.db");
        std::fs::write(&db, b"").unwrap();
        let again = take(&db, Duration::ZERO).expect("a free lock is a turn at once");
        drop(again);
        let first = take(&db, Duration::ZERO).expect("a dropped turn is handed back at once");
        let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let waiters: Vec<_> = (0..3)
            .map(|i| {
                let (db, order) = (db.clone(), order.clone());
                std::thread::sleep(Duration::from_millis(20));
                std::thread::spawn(move || {
                    let t = take(&db, Duration::from_secs(2)).expect("a turn");
                    order.lock().unwrap().push(i);
                    drop(t);
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(50));
        let late = take(&db, Duration::from_millis(30)).expect("the late one keeps its place");
        let later =
            take(&db, Duration::from_millis(30)).expect("a second late one keeps its place");
        drop(first);
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            order.lock().unwrap().is_empty(),
            "no waiter is served while an overdue one has not written"
        );
        drop(late);
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            order.lock().unwrap().is_empty(),
            "no waiter is served while the second overdue one has not written"
        );
        let handed = std::time::Instant::now();
        drop(later);
        for w in waiters {
            w.join().unwrap();
        }
        assert!(
            handed.elapsed() < crate::test_budget::ceiling(Duration::from_millis(1500)),
            "a dropped place hands the lock on at once, not at the waiters' patience"
        );
        let q = turns_of(&db);
        let q = q.queue.lock().unwrap();
        assert!(!q.taken, "every turn was handed back");
        assert_eq!(q.overdue, 0);
        assert!(q.waiting.is_empty());
        assert_eq!(
            *order.lock().unwrap(),
            vec![0, 1, 2],
            "first come, first served"
        );
        assert!(take(std::path::Path::new(":memory:"), Duration::ZERO).is_none());
    }
}

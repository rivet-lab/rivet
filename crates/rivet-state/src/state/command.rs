//! The one owner of a command's state: it opens the store at the first use and lends the open one afterwards.

use crate::error::Result;
use crate::state::kept::Kept;
use crate::state::{StateRef, StateStore};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};

/// A store on loan; it is free for the next borrower when dropped.
pub type Lent<'c> = MutexGuard<'c, StateStore>;

/// An open store, and the one opened when this one was taken.
struct Slot {
    store: Mutex<StateStore>,
    next: OnceLock<Box<Slot>>,
}

impl Slot {
    /// A slot for `store`.
    fn of(store: StateStore) -> Box<Self> {
        Box::new(Self {
            store: Mutex::new(store),
            next: OnceLock::new(),
        })
    }
}

/// Where `store` is open, and what its command was told by it.
fn told_to(store: &StateStore) -> (StateRef, std::sync::Arc<Kept>) {
    (store.state_ref().clone(), store.db.kept.clone())
}

/// How the state of the config at a path is reached.
pub type StateOf = fn(&str) -> CommandState;

/// The state of one command: as many open stores as it uses at one time.
pub struct CommandState {
    config_path: String,
    first: OnceLock<Box<Slot>>,
    /// Where the first store was opened, so that every later one is opened there too.
    at: OnceLock<(StateRef, std::sync::Arc<Kept>)>,
    #[cfg(test)]
    dialled: std::sync::atomic::AtomicUsize,
}

impl CommandState {
    /// The state that the config at `config_path` uses; nothing is opened yet.
    pub fn of(config_path: &str) -> Self {
        Self {
            config_path: config_path.to_string(),
            first: OnceLock::new(),
            at: OnceLock::new(),
            #[cfg(test)]
            dialled: Default::default(),
        }
    }

    /// The state `store` is open on, for the threads a step starts; what they open closes with this.
    pub fn beside(store: &StateStore) -> Self {
        Self {
            config_path: String::new(),
            first: OnceLock::new(),
            at: OnceLock::from(told_to(store)),
            #[cfg(test)]
            dialled: Default::default(),
        }
    }

    /// The config whose state this is.
    pub fn config_path(&self) -> &str {
        &self.config_path
    }

    /// The store alone, for a holder that outlives the step that opened it.
    pub fn into_store(mut self) -> Result<StateStore> {
        match self.first.take() {
            Some(slot) if !slot.store.is_poisoned() => Ok(slot
                .store
                .into_inner()
                .unwrap_or_else(PoisonError::into_inner)),
            Some(_) | None => self.open(),
        }
    }

    /// Ask the state again for what other processes wrote.
    pub fn reread(&self) {
        if let Some((_, kept)) = self.at.get() {
            kept.forget();
        }
    }

    /// Close every store, before the command leaves its work to other processes.
    pub fn close(&mut self) {
        self.reread();
        self.first = OnceLock::new();
    }

    /// A store nobody uses now: an open one, or a new one when each is taken.
    pub fn store(&self) -> Result<Lent<'_>> {
        loop {
            match self.free() {
                Ok(store) => return Ok(store),
                Err(mut last) => {
                    let mut opened = Slot::of(self.open()?);
                    while let Err(taken) = last.set(opened) {
                        opened = taken;
                        last = self.last();
                    }
                }
            }
        }
    }

    /// The first open store nobody uses, or where to put one more.
    fn free(&self) -> std::result::Result<Lent<'_>, &OnceLock<Box<Slot>>> {
        let mut link = &self.first;
        while let Some(slot) = link.get() {
            if let Ok(store) = slot.store.try_lock() {
                return Ok(store);
            }
            link = &slot.next;
        }
        Err(link)
    }

    /// The end of the chain of open stores.
    fn last(&self) -> &OnceLock<Box<Slot>> {
        let mut link = &self.first;
        while let Some(slot) = link.get() {
            link = &slot.next;
        }
        link
    }

    /// [`Self::store`] for a reader: `None` when there is no state yet, which is then not created.
    pub fn store_if_present(&self) -> Result<Option<Lent<'_>>> {
        if self.first.get().is_none() {
            let Some(found) = StateStore::open_if_present(&self.config_path)? else {
                return Ok(None);
            };
            self.keep(found);
        }
        self.store().map(Some)
    }

    /// Open one more store where the first one is.
    fn open(&self) -> Result<StateStore> {
        #[cfg(test)]
        self.dialled
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        match self.at.get() {
            Some((at, kept)) => {
                let mut store = StateStore::open_at_ref(at)?;
                store.db.kept = kept.clone();
                Ok(store)
            }
            None => {
                let store = StateStore::open(&self.config_path)?;
                self.at.get_or_init(|| told_to(&store));
                Ok(store)
            }
        }
    }

    /// Take `store` in as the first one.
    fn keep(&self, store: StateStore) {
        self.at.get_or_init(|| told_to(&store));
        self.first.get_or_init(|| Slot::of(store));
    }

    /// The state of a command that runs over `store`.
    #[cfg(any(test, feature = "testkit"))]
    pub fn over(store: StateStore) -> Self {
        let state = Self::of("");
        state.keep(store);
        state
    }

    /// How many stores are open.
    #[cfg(any(test, feature = "testkit"))]
    pub fn open_stores(&self) -> usize {
        std::iter::successors(self.first.get(), |slot| slot.next.get()).count()
    }
}

#[cfg(test)]
mod tests {
    use crate::state::{CommandState, StateStore};

    /// A config path in a fresh directory.
    fn config(dir: &tempfile::TempDir) -> String {
        dir.path().join("rivet.yaml").display().to_string()
    }

    #[test]
    fn steps_in_turn_use_one_store_and_steps_at_once_one_each() {
        let dir = tempfile::tempdir().unwrap();
        let state = CommandState::of(&config(&dir));
        assert_eq!(state.open_stores(), 0, "nothing is opened before a use");
        for _ in 0..3 {
            state.store().unwrap().cursors().list_all().unwrap();
        }
        assert_eq!(state.open_stores(), 1);
        let both = (state.store().unwrap(), state.store().unwrap());
        assert_eq!(state.open_stores(), 2);
        drop(both);
        let again = (state.store().unwrap(), state.store().unwrap());
        assert_eq!(state.open_stores(), 2, "a returned store is lent again");
        drop(again);
    }

    #[test]
    fn workers_that_open_at_once_keep_every_store_they_opened() {
        let dir = tempfile::tempdir().unwrap();
        let state = CommandState::of(&config(&dir));
        drop(state.store().unwrap());
        let all = std::sync::Barrier::new(8);
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    all.wait();
                    let store = state.store().unwrap();
                    all.wait();
                    drop(store);
                });
            }
        });
        assert_eq!(state.open_stores(), 8);
        assert_eq!(state.dialled.into_inner(), 8);
    }

    #[test]
    fn a_reader_creates_no_state_and_finds_the_one_that_is_there() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir);
        let state = CommandState::of(&config);
        assert!(state.store_if_present().unwrap().is_none());
        assert!(!StateStore::state_db_path(&config).exists());
        drop(state.store().unwrap());
        assert!(
            CommandState::of(&config)
                .store_if_present()
                .unwrap()
                .is_some()
        );
        drop(state.store_if_present().unwrap());
        assert_eq!(state.open_stores(), 1);
    }

    #[test]
    fn a_store_whose_borrower_panicked_is_not_lent_again() {
        let dir = tempfile::tempdir().unwrap();
        let state = CommandState::of(&config(&dir));
        let ended = std::thread::scope(|s| {
            s.spawn(|| {
                let _store = state.store().unwrap();
                panic!("a worker");
            })
            .join()
        });
        assert!(ended.is_err());
        drop(state.store().unwrap());
        assert_eq!(state.open_stores(), 2);
    }

    #[test]
    fn a_state_that_cannot_be_opened_is_asked_for_again() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("later");
        let state = CommandState::of(&missing.join("rivet.yaml").display().to_string());
        assert!(state.store().is_err());
        std::fs::create_dir(&missing).unwrap();
        assert!(state.store().is_ok());
    }
}

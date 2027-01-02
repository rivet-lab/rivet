//! The one owner of a command's state: it opens the store at the first use and lends the open one afterwards.

use crate::error::Result;
use crate::state::{StateRef, StateStore};
use std::sync::{Mutex, MutexGuard, OnceLock, TryLockError};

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

/// The state of one command: as many open stores as it uses at one time.
pub struct CommandState {
    config_path: String,
    first: OnceLock<Box<Slot>>,
    /// Where the first store was opened, so that every later one is opened there too.
    at: OnceLock<StateRef>,
}

impl CommandState {
    /// The state that the config at `config_path` uses; nothing is opened yet.
    pub fn of(config_path: &str) -> Self {
        Self {
            config_path: config_path.to_string(),
            first: OnceLock::new(),
            at: OnceLock::new(),
        }
    }

    /// A store nobody uses now: an open one, or a new one when each is taken.
    pub fn store(&self) -> Result<Lent<'_>> {
        let mut link = &self.first;
        loop {
            let slot = match link.get() {
                Some(slot) => slot,
                None => {
                    let opened = Slot::of(self.open()?);
                    link.get_or_init(|| opened)
                }
            };
            match slot.store.try_lock() {
                Ok(store) => return Ok(store),
                Err(TryLockError::WouldBlock | TryLockError::Poisoned(_)) => link = &slot.next,
            }
        }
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
        match self.at.get() {
            Some(at) => StateStore::open_at_ref(at),
            None => {
                let store = StateStore::open(&self.config_path)?;
                self.at.get_or_init(|| store.state_ref().clone());
                Ok(store)
            }
        }
    }

    /// Take `store` in as the first one.
    fn keep(&self, store: StateStore) {
        self.at.get_or_init(|| store.state_ref().clone());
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

//! The stand locks (ADR-0043 S3): one file per container, shared by the cells that use the server, exclusive to a cell that changes it.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// How a cell holds a stand entry; the later variant is the stronger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scope {
    /// The cell touches only objects it named itself.
    ObjectsOnly,
    /// As `ObjectsOnly`, and no other cell in turn runs beside it.
    InTurn,
    /// The cell changes the server.
    ServerGlobal,
}

impl Scope {
    /// The word a wait line names the scope by.
    fn word(self) -> &'static str {
        match self {
            Scope::ObjectsOnly => "shared",
            Scope::InTurn => "in turn",
            Scope::ServerGlobal => "exclusive",
        }
    }
}

/// Why a lock was not taken.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    /// The process holds `container` shared and asks for it exclusive.
    Raise { container: String },
    /// `container` sorts before `held`, which the process already holds.
    OutOfOrder { container: String, held: String },
    /// Another process holds `container` against a process of many cells, which cannot wait for it.
    Busy { container: String },
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refused::Raise { container } => write!(
                f,
                "stand lock `{container}` is held shared and cannot become exclusive: declare the entry once, as `Alone`"
            ),
            Refused::OutOfOrder { container, held } => write!(
                f,
                "stand lock `{container}` asked for while `{held}` is held: declare both entries in one `needs`"
            ),
            Refused::Busy { container } => write!(
                f,
                "stand lock `{container}` is held by another run: use `cargo nextest run`, where a cell can wait for it"
            ),
        }
    }
}

/// The locks one process holds, each until it is dropped.
#[derive(Debug)]
pub struct Locks {
    dir: PathBuf,
    one_cell: bool,
    held: BTreeMap<String, (Scope, File)>,
}

impl Locks {
    /// No lock yet, the files in `dir`; `one_cell` when the process runs one cell, so an order that could wait for ever is that cell's own.
    pub fn in_dir(dir: &Path, one_cell: bool) -> Self {
        Self {
            dir: dir.to_path_buf(),
            one_cell,
            held: BTreeMap::new(),
        }
    }

    /// Hold every container of `wanted`, waiting for each in name order; a container asked for twice takes the stronger scope.
    pub fn take(&mut self, wanted: &[(&str, Scope)]) -> Result<(), Refused> {
        let mut fresh: BTreeMap<String, Scope> = BTreeMap::new();
        for (container, scope) in wanted.iter().flat_map(|(c, scope)| files_of(c, *scope)) {
            match self.held.get(&container) {
                Some((held, _)) if *held >= scope => {}
                Some(_) => return Err(Refused::Raise { container }),
                None => {
                    let kept = fresh.entry(container).or_insert(scope);
                    *kept = (*kept).max(scope);
                }
            }
        }
        let last = self.held.keys().next_back().cloned();
        for (container, scope) in fresh {
            let late = last.as_ref().filter(|last| container < **last);
            let file = match late {
                None => self.wait(&container, scope),
                Some(held) if self.one_cell => {
                    return Err(Refused::OutOfOrder {
                        container,
                        held: held.clone(),
                    });
                }
                Some(_) => self.now(&container, scope)?,
            };
            self.held.insert(container, (scope, file));
        }
        Ok(())
    }

    /// Let whoever waits for a container of this cell go first, then hold them all again; a process of many cells keeps its locks, for they are not one cell's to give.
    pub fn let_waiters_pass(&mut self) {
        if !self.one_cell {
            return;
        }
        let held = std::mem::take(&mut self.held);
        for (container, (scope, file)) in &held {
            assert_ne!(
                *scope,
                Scope::ServerGlobal,
                "`{container}` is held alone: the cell that changes a server keeps it to its end"
            );
            file.unlock()
                .unwrap_or_else(|e| panic!("unlock {container}: {e}"));
        }
        for (container, (scope, _)) in held {
            let file = self.wait(&container, scope);
            self.held.insert(container, (scope, file));
        }
    }

    /// The lock file of `container`, held in `scope` once its turnstile let this process through.
    fn wait(&self, container: &str, scope: Scope) -> File {
        let turnstile = self.open(&format!("rivet-stand-{container}.turnstile"));
        hold(&turnstile, scope, container);
        let lock = self.open(&format!("rivet-stand-{container}.lock"));
        hold(&lock, scope, container);
        turnstile
            .unlock()
            .unwrap_or_else(|e| panic!("unlock the turnstile of {container}: {e}"));
        lock
    }

    /// The lock file of `container`, held in `scope` when it is free at once: a process of many cells never waits out of order.
    fn now(&self, container: &str, scope: Scope) -> Result<File, Refused> {
        let lock = self.open(&format!("rivet-stand-{container}.lock"));
        match try_hold(&lock, scope) {
            Ok(()) => Ok(lock),
            Err(TryLockError::WouldBlock) => Err(Refused::Busy {
                container: container.to_string(),
            }),
            Err(TryLockError::Error(e)) => panic!("flock on {container}: {e}"),
        }
    }

    /// `name` in the lock directory, created when absent.
    fn open(&self, name: &str) -> File {
        let path = self.dir.join(name);
        OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .unwrap_or_else(|e| panic!("open lock {}: {e}", path.display()))
    }
}

impl Drop for Locks {
    /// Unlock every descriptor itself, so a copy in a child process keeps nothing locked.
    fn drop(&mut self) {
        for (_, file) in self.held.values() {
            let _ = file.unlock();
        }
    }
}

/// The lock files a cell in `scope` on `container` holds; the file of a turn sorts before every container's, so no cell waits for its turn with a server held.
fn files_of(container: &str, scope: Scope) -> Vec<(String, Scope)> {
    match scope {
        Scope::ObjectsOnly | Scope::ServerGlobal => vec![(container.to_string(), scope)],
        Scope::InTurn => vec![
            (format!(".turn-{container}"), Scope::InTurn),
            (container.to_string(), Scope::ObjectsOnly),
        ],
    }
}

/// Lock `file` in `scope` when it is free now.
fn try_hold(file: &File, scope: Scope) -> Result<(), TryLockError> {
    match scope {
        Scope::ObjectsOnly => file.try_lock_shared(),
        Scope::InTurn | Scope::ServerGlobal => file.try_lock(),
    }
}

/// Lock `file` in `scope`, saying on stderr what it waits for when it is not free at once.
fn hold(file: &File, scope: Scope, container: &str) {
    if try_hold(file, scope).is_ok() {
        return;
    }
    let from = std::time::Instant::now();
    let held = match scope {
        Scope::ObjectsOnly => file.lock_shared(),
        Scope::InTurn | Scope::ServerGlobal => file.lock(),
    };
    held.unwrap_or_else(|e| panic!("flock on {container}: {e}"));
    eprintln!(
        "RIVET-STAND-LOCK waited {:.1}s for {container} ({})",
        from.elapsed().as_secs_f64(),
        scope.word()
    );
}

/// The locks of this process: taken by its need declarations, released when it ends.
pub fn process_locks(one_cell: bool) -> MutexGuard<'static, Locks> {
    static LOCKS: std::sync::OnceLock<Mutex<Locks>> = std::sync::OnceLock::new();
    LOCKS
        .get_or_init(|| Mutex::new(Locks::in_dir(Path::new("/tmp"), one_cell)))
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

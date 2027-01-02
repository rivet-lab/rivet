//! The engine a generated cell drives, recorded where the harness opens one and checked when the cell ends.

use rivet::config::SourceType;
use rivet::config::capability::EngineCapabilities as _;
use std::sync::{Mutex, MutexGuard, PoisonError};

struct Run {
    cell: SourceType,
    gate_only: bool,
    opened: bool,
}

static RUN: Mutex<Option<Run>> = Mutex::new(None);

/// The process's one open cell; nextest runs one test per process, so every thread of the test sees it.
fn run() -> MutexGuard<'static, Option<Run>> {
    RUN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A generated cell's claim of the engine it drives; on drop, the engines the harness opened must be that one alone.
pub struct Driven;

impl Driven {
    /// A cell of `cell` that runs on a CI stack.
    pub fn stack(cell: SourceType) -> Self {
        Self::begin(cell, false)
    }

    /// A cell of `cell` marked `live+gate-only`: it may reach a second compose service.
    pub fn gate_only(cell: SourceType) -> Self {
        Self::begin(cell, true)
    }

    fn begin(cell: SourceType, gate_only: bool) -> Self {
        let mut slot = run();
        if let Some(open) = slot.as_ref() {
            let (open, opened) = (open.cell.label(), cell.label());
            drop(slot);
            panic!(
                "a cell opens one Driven: the {open} cell is open and a {opened} one was opened inside it"
            );
        }
        *slot = Some(Run {
            cell,
            gate_only,
            opened: false,
        });
        Self
    }
}

impl Drop for Driven {
    fn drop(&mut self) {
        let run = run().take();
        if let Some(run) = run.filter(|run| !run.opened && !std::thread::panicking()) {
            panic!(
                "the {} cell opened no engine at all; a generated cell drives the engine it names",
                run.cell.label()
            );
        }
    }
}

/// Record that the running generated cell opened `kind`, stopping it when `kind` is not the engine the cell names; a test that is no generated cell records nothing.
pub fn drove(kind: SourceType) {
    let foreign = {
        let mut slot = run();
        slot.as_mut().and_then(|run| {
            if kind == run.cell {
                run.opened = true;
                None
            } else {
                Some(run.cell)
            }
        })
    };
    if let Some(cell) = foreign.filter(|_| !std::thread::panicking()) {
        panic!(
            "the {} cell drove {}; a generated cell drives only the engine it names",
            cell.label(),
            kind.label()
        );
    }
}

/// Record the engine a persisted source key names; a key no engine has is a wiring fault.
pub fn drove_key(key: &str) {
    match SourceType::from_key_name(key) {
        Some(kind) => drove(kind),
        None => panic!("`{key}` is no engine's source key"),
    }
}

/// Record the engine a source URL's scheme names; a scheme no engine reads (a file path, an object store) records nothing.
pub fn drove_url(url: &str) {
    if let Some(kind) = SourceType::from_url_scheme(url) {
        drove(kind);
    }
}

/// Stop a generated cell that reaches the compose service `service` without being marked `live+gate-only`.
pub fn require_gate_only(service: &str) {
    let cell = run()
        .as_ref()
        .filter(|run| !run.gate_only)
        .map(|run| run.cell);
    if let Some(cell) = cell {
        panic!(
            "the {} cell reaches the `{service}` service, which no CI stack starts; its ignore reason must be `live+gate-only`",
            cell.label()
        );
    }
}

/// Record that the running generated cell reaches the second compose service `service` of engine `kind`.
pub fn reach_second_service(kind: SourceType, service: &str) {
    drove(kind);
    require_gate_only(service);
}

#[cfg(test)]
pub(crate) mod tests {
    use super::{
        Driven, Mutex, SourceType, drove, drove_key, drove_url, reach_second_service,
        require_gate_only,
    };
    use std::panic::{AssertUnwindSafe, catch_unwind};

    /// Held by every test that opens a cell or an endpoint in one process with them.
    pub(crate) static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

    fn message(result: std::thread::Result<()>) -> String {
        let payload = result.expect_err("the cell was not stopped");
        payload
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default()
    }

    /// A cell that opens another engine than the one it names is stopped where it opens it, whatever the body did to pick the engine.
    #[test]
    fn a_cell_that_opens_another_engine_is_stopped() {
        let _one = ONE_AT_A_TIME.lock();
        let stopped = message(catch_unwind(AssertUnwindSafe(|| {
            let _driven = Driven::stack(SourceType::Postgres);
            drove(SourceType::Postgres);
            drove_key(&"ORACLE".to_lowercase());
        })));
        assert!(
            stopped.contains("the postgres cell drove oracle"),
            "{stopped}"
        );
    }

    /// A cell that opens only its own engine, through a type, a persisted key or a URL, ends clean.
    #[test]
    fn a_cell_that_opens_its_own_engine_ends_clean() {
        let _one = ONE_AT_A_TIME.lock();
        let _driven = Driven::stack(SourceType::Mysql);
        drove(SourceType::Mysql);
        drove_key("mysql");
        drove_url("mysql://h:1/d");
        drove_url("file:///x");
    }

    /// A cell that opens no engine stopped nothing it names.
    #[test]
    fn a_cell_that_opens_no_engine_is_stopped() {
        let _one = ONE_AT_A_TIME.lock();
        let stopped = message(catch_unwind(AssertUnwindSafe(|| {
            let _driven = Driven::stack(SourceType::Mssql);
        })));
        assert!(stopped.contains("opened no engine"), "{stopped}");
    }

    /// A second service is reached only by a cell marked `live+gate-only`.
    #[test]
    fn a_second_service_is_reached_only_by_a_gate_only_cell() {
        let _one = ONE_AT_A_TIME.lock();
        let stopped = message(catch_unwind(AssertUnwindSafe(|| {
            let _driven = Driven::stack(SourceType::Oracle);
            reach_second_service(SourceType::Oracle, "svc-two");
        })));
        assert!(stopped.contains("`live+gate-only`"), "{stopped}");
        let _driven = Driven::gate_only(SourceType::Oracle);
        reach_second_service(SourceType::Oracle, "svc-two");
    }

    /// A test that is no generated cell records and stops nothing.
    #[test]
    fn a_test_that_is_no_generated_cell_is_not_checked() {
        let _one = ONE_AT_A_TIME.lock();
        drove(SourceType::Mongo);
        drove_key("postgres");
        require_gate_only("svc-two");
    }

    /// An engine a spawned thread opens is seen by the cell that spawned it.
    #[test]
    fn a_thread_a_cell_spawns_is_seen() {
        let _one = ONE_AT_A_TIME.lock();
        let stopped = message(catch_unwind(AssertUnwindSafe(|| {
            let _driven = Driven::stack(SourceType::Postgres);
            drove(SourceType::Postgres);
            let thread = std::thread::spawn(|| drove(SourceType::Oracle));
            let panic = thread.join().expect_err("the thread was not stopped");
            std::panic::resume_unwind(panic);
        })));
        assert!(
            stopped.contains("the postgres cell drove oracle"),
            "{stopped}"
        );
    }

    /// A cell opens one `Driven`: a second, of any kind, opened inside it is refused.
    #[test]
    fn a_cell_opens_one_driven() {
        let _one = ONE_AT_A_TIME.lock();
        for relabel in [Driven::gate_only, Driven::stack] {
            let stopped = message(catch_unwind(AssertUnwindSafe(|| {
                let _driven = Driven::stack(SourceType::Oracle);
                let _again = relabel(SourceType::Oracle);
            })));
            assert!(stopped.contains("a cell opens one Driven"), "{stopped}");
        }
    }
}

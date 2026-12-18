//! The engine a generated cell drives, recorded where the harness opens one and checked when the cell ends.

use rivet::config::SourceType;
use std::cell::RefCell;

struct Run {
    cell: SourceType,
    gate_only: bool,
    opened: bool,
}

thread_local! {
    static RUN: RefCell<Option<Run>> = const { RefCell::new(None) };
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
        RUN.with(|r| {
            *r.borrow_mut() = Some(Run {
                cell,
                gate_only,
                opened: false,
            })
        });
        Self
    }
}

impl Drop for Driven {
    fn drop(&mut self) {
        let run = RUN.with(|r| r.borrow_mut().take());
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
    let foreign = RUN.with(|r| {
        let mut slot = r.borrow_mut();
        let run = slot.as_mut()?;
        if kind == run.cell {
            run.opened = true;
            None
        } else {
            Some(run.cell)
        }
    });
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

/// Stop a generated cell that reaches the compose service `service` without being marked `live+gate-only`.
pub fn require_gate_only(service: &str) {
    let cell = RUN.with(|r| {
        r.borrow()
            .as_ref()
            .filter(|run| !run.gate_only)
            .map(|run| run.cell)
    });
    if let Some(cell) = cell {
        panic!(
            "the {} cell reaches the `{service}` service, which no CI stack starts; its ignore reason must be `live+gate-only`",
            cell.label()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};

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

    /// A cell that opens only its own engine, through a type or a persisted key, ends clean.
    #[test]
    fn a_cell_that_opens_its_own_engine_ends_clean() {
        let _driven = Driven::stack(SourceType::Mysql);
        drove(SourceType::Mysql);
        drove_key("mysql");
    }

    /// A cell that opens no engine stopped nothing it names.
    #[test]
    fn a_cell_that_opens_no_engine_is_stopped() {
        let stopped = message(catch_unwind(AssertUnwindSafe(|| {
            let _driven = Driven::stack(SourceType::Mssql);
        })));
        assert!(stopped.contains("opened no engine"), "{stopped}");
    }

    /// A second service is reached only by a cell marked `live+gate-only`.
    #[test]
    fn a_second_service_is_reached_only_by_a_gate_only_cell() {
        let stopped = message(catch_unwind(AssertUnwindSafe(|| {
            let _driven = Driven::stack(SourceType::Oracle);
            require_gate_only("svc-two");
        })));
        assert!(stopped.contains("`live+gate-only`"), "{stopped}");
        let _driven = Driven::gate_only(SourceType::Oracle);
        require_gate_only("svc-two");
        drove(SourceType::Oracle);
    }

    /// A test that is no generated cell records and stops nothing.
    #[test]
    fn a_test_that_is_no_generated_cell_is_not_checked() {
        drove(SourceType::Mongo);
        drove_key("postgres");
        require_gate_only("svc-two");
    }
}

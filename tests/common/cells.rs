//! The generator of live cells: one `#[test]` per state backend a body is graded over.
//!
//! `state_cells!(fn body);` expands a plain `fn(&StateCell)` into the module `body` with one cell per
//! state backend, `body::<backend>`; a cell owns the state it runs on and reads it back through the same [`StateDb`].
//! `state_cells!(name, fn body, per engine);` expands a plain `fn<E>(&StateCell)` into `name::<backend>::<engine>`,
//! one cell per state backend and source engine.

#![allow(unused_macros)]

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use super::Rig;
use super::state::ScratchStateSchema;
use super::state_db::{StateBackend, StateDb};

/// The state one generated cell runs on: SQLite beside the rig's config, or a schema of its own on the state server.
pub struct StateCell {
    backend: StateBackend,
    schema: Option<ScratchStateSchema>,
    refused: AtomicBool,
}

impl StateCell {
    /// A cell's state for `backend`; a Postgres cell gets a schema nobody else reads, already migrated.
    pub fn new(backend: StateBackend) -> Self {
        let schema = match backend {
            StateBackend::Sqlite => None,
            StateBackend::Postgres => {
                let schema = ScratchStateSchema::new("cell");
                rivet::state::StateStore::open_at_ref(&rivet::state::StateRef::Postgres(
                    schema.url().into(),
                ))
                .expect("migrate the cell's state schema");
                Some(schema)
            }
        };
        Self {
            backend,
            schema,
            refused: AtomicBool::new(false),
        }
    }

    /// Marks a cell whose engine is refused before any run, so its state holds none.
    pub fn refused_before_any_run(&self) {
        self.refused.store(true, Ordering::Relaxed);
    }

    /// The backend this cell runs on.
    pub fn backend(&self) -> StateBackend {
        self.backend
    }

    /// The `RIVET_STATE_URL` the cell's runs and reads use; empty pins SQLite whatever the gate grades.
    pub fn url(&self) -> String {
        self.schema
            .as_ref()
            .map(ScratchStateSchema::url)
            .unwrap_or_default()
    }

    /// `rig` with its state on this cell's backend.
    pub fn rig(&self, rig: Rig) -> Rig {
        rig.on_state(self.url())
    }

    /// The reader of the state the cell's runs left, for the config at `cfg`.
    pub fn db(&self, cfg: &Path) -> StateDb {
        StateDb::for_run(cfg, &[("RIVET_STATE_URL", self.url().as_str())])
    }
}

impl Drop for StateCell {
    /// A Postgres cell that ends with no run row in its own schema ran on some other state.
    fn drop(&mut self) {
        let Some(schema) = &self.schema else { return };
        if std::thread::panicking() || self.refused.load(Ordering::Relaxed) {
            return;
        }
        let runs: i64 = schema
            .client()
            .query_one("SELECT count(*) FROM run_status", &[])
            .expect("read the cell's run_status")
            .get(0);
        assert!(
            runs > 0,
            "the Postgres cell's schema `{}` holds no run: its runs did not use the state the cell owns",
            schema.name
        );
    }
}

/// Whether two strings are byte-equal, usable in a const assertion.
pub const fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// Applies `$emit!($label, $Variant, args..)` once per state backend; a variant of `StateBackend` without a row stops the build.
macro_rules! backend_axis {
    ($emit:ident $args:tt) => {
        backend_axis!(@each $emit $args;
            sqlite: Sqlite;
            postgres: Postgres;
        );
    };
    (@each $emit:ident $args:tt; $($label:ident: $variant:ident;)+) => {
        const _: fn($crate::common::StateBackend) = |b| match b {
            $($crate::common::StateBackend::$variant => {})+
        };
        $(
            const _: () = assert!(
                $crate::common::same(stringify!($label), $crate::common::StateBackend::$variant.label()),
                "a cell's name is its backend's label"
            );
            $emit!($label, $variant, $args);
        )+
    };
}

/// One live `#[test]` named by its backend, running the plain `fn(&StateCell)` body on that backend.
macro_rules! backend_fn_cell {
    ($label:ident, $variant:ident, ($body:ident)) => {
        #[test]
        #[ignore = "live: requires docker compose stand"]
        fn $label() {
            $body(&$crate::common::StateCell::new(
                $crate::common::StateBackend::$variant,
            ))
        }
    };
}

/// A module named by the backend whose `#[test]`s are one per engine, each running the plain `fn<E>(&StateCell)` body.
macro_rules! backend_engine_cells {
    ($label:ident, $variant:ident, ($body:ident)) => {
        pub mod $label {
            use super::*;

            engine_axis!($variant, $body;
                postgres: Postgres;
                mysql: Mysql;
                mssql: Mssql;
                #[cfg(feature = "oracle")]
                oracle: Oracle;
                mongo: Mongo;
            );
        }
    };
}

/// One `#[test]` per engine row, named by the engine's label; a `SourceType` variant without a row stops the build.
macro_rules! engine_axis {
    ($variant:ident, $body:ident; $($(#[cfg($($gate:tt)*)])? $test:ident: $kind:ident;)+) => {
        const _: fn(rivet::config::SourceType) = |k| match k {
            $(
                $(#[cfg($($gate)*)])?
                rivet::config::SourceType::$kind => {}
                $(#[cfg(not($($gate)*))] rivet::config::SourceType::$kind => {})?
            )+
        };
        $(
            $(#[cfg($($gate)*)])?
            const _: () = assert!(
                $crate::common::same(stringify!($test), rivet::config::SourceType::$kind.label()),
                "a cell's test name is its engine's label"
            );

            $(#[cfg($($gate)*)])?
            #[test]
            #[ignore = "live: requires docker compose stand"]
            fn $test() {
                $body::<$kind>(&$crate::common::StateCell::new(
                    $crate::common::StateBackend::$variant,
                ))
            }
        )+
    };
}

/// The generated cells of one body: a module named after it with a `#[test]` per state backend, and per engine under it for `per engine`.
macro_rules! state_cells {
    (fn $body:ident) => {
        pub mod $body {
            use super::*;

            backend_axis!(backend_fn_cell($body));
        }
    };
    ($name:ident, fn $body:ident, per engine) => {
        pub mod $name {
            use super::*;

            backend_axis!(backend_engine_cells($body));
        }
    };
}

pub(crate) use backend_axis;
pub(crate) use backend_engine_cells;
pub(crate) use backend_fn_cell;
pub(crate) use engine_axis;
pub(crate) use state_cells;

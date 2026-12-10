//! The generator of live cells: one `#[test]` per value of each axis a body is graded over.
//!
//! `boundary_cells!` is the only macro. Its two body kinds share the state-backend axis, so a cell
//! owns the state it runs on and reads it back through the same [`StateDb`]:
//!
//! - `boundary_cells!(name, Body);` a `Scenario` body, graded per engine and per backend: `name::<backend>::<engine>`.
//! - `boundary_cells!(name, fn body);` a plain `fn(&StateCell)`, graded per backend: `name::<backend>`; `boundary_cells!(fn body);` names the cell after its body.
//! - `boundary_cells!(name, fn body, per engine);` a plain `fn<E>(&StateCell)`, graded per engine and per backend.

#![allow(dead_code, unused_macros, unused_imports)]

use std::path::Path;

use super::Rig;
use super::state::ScratchStateSchema;
use super::state_db::{StateBackend, StateDb};

/// The state one generated cell runs on: SQLite beside the rig's config, or a schema of its own on the state server.
pub struct StateCell {
    backend: StateBackend,
    schema: Option<ScratchStateSchema>,
}

impl StateCell {
    /// A cell's state for `backend`; a Postgres cell gets a schema nobody else reads.
    pub fn new(backend: StateBackend) -> Self {
        let schema = match backend {
            StateBackend::Sqlite => None,
            StateBackend::Postgres => Some(ScratchStateSchema::new("cell")),
        };
        Self { backend, schema }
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

/// A module named by the backend whose `#[test]`s are one per engine, each running `$leaf!(Engine, Backend, args..)`.
macro_rules! backend_engine_cells {
    ($label:ident, $variant:ident, ($leaf:ident, $body:ident)) => {
        pub mod $label {
            use super::*;

            engine_axis!($leaf, $variant, $body;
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
    ($leaf:ident, $variant:ident, $body:ident; $($(#[cfg($($gate:tt)*)])? $test:ident: $kind:ident;)+) => {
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
                $leaf!($kind, $variant, $body)
            }
        )+
    };
}

/// The body of an engine cell of a `Scenario` body.
macro_rules! scenario_leaf {
    ($kind:ident, $variant:ident, $body:ident) => {{
        println!("guarantees at stake in this cell: {HOLDS:?}");
        run_cell::<$kind, $body>(
            rivet::config::SourceType::$kind,
            $crate::common::StateCell::new($crate::common::StateBackend::$variant),
        )
    }};
}

/// The body of an engine cell of a plain `fn<E>(&StateCell)` body.
macro_rules! plain_leaf {
    ($kind:ident, $variant:ident, $body:ident) => {
        $body::<$kind>(&$crate::common::StateCell::new(
            $crate::common::StateBackend::$variant,
        ))
    };
}

/// The generated cells of one body; see the module doc for the three body kinds and their ids.
macro_rules! boundary_cells {
    (fn $name:ident) => {
        boundary_cells!($name, fn $name);
    };
    ($name:ident, fn $body:ident) => {
        pub mod $name {
            use super::*;

            backend_axis!(backend_fn_cell($body));
        }
    };
    ($name:ident, fn $body:ident, per engine) => {
        pub mod $name {
            use super::*;

            backend_axis!(backend_engine_cells(plain_leaf, $body));
        }
    };
    ($scenario:ident, $body:ident) => {
        pub mod $scenario {
            use super::*;

            /// Guarantees this boundary's body holds, declared on the body itself.
            pub const HOLDS: &[Guarantee] = <$body as Scenario>::GUARANTEES;

            backend_axis!(backend_engine_cells(scenario_leaf, $body));
        }
    };
}

pub(crate) use backend_axis;
pub(crate) use backend_engine_cells;
pub(crate) use backend_fn_cell;
pub(crate) use boundary_cells;
pub(crate) use engine_axis;
pub(crate) use plain_leaf;
pub(crate) use scenario_leaf;

//! The one generator of live cells: a module per body and a `#[test]` per value of the axis the body is graded over.
//!
//! `cells!(fn body);` expands a plain `fn(&StateCell)` into the module `body` with one cell per state backend,
//! `body::<backend>`; a cell owns the state it runs on and reads it back through the same [`StateDb`].
//! `cells!(body: f; rows..)` expands the runner axis: a module per `UnitPhase` with a cell per runner row of each engine,
//! each running `f(&ROW, phase, kind)` on the row by value; a `SourceType` or `StateBackend` without a row stops the build.

#![allow(unused_macros)]

use std::cell::OnceCell;
use std::path::Path;

use crate::common::Rig;
use crate::common::need::{Needs, PostgresState, needs, needs_source};
use crate::common::state::ScratchStateSchema;
use crate::common::state_db::{StateBackend, StateDb};
use rivet::config::SourceType;

/// The state one generated cell runs on: SQLite beside the rig's config, or a schema of its own on the state server.
pub struct StateCell {
    backend: StateBackend,
    schema: OnceCell<ScratchStateSchema>,
}

impl StateCell {
    /// A cell's state for `backend`; nothing is opened until the cell first asks where it is.
    pub fn new(backend: StateBackend) -> Self {
        Self {
            backend,
            schema: OnceCell::new(),
        }
    }

    /// The backend this cell runs on.
    pub fn backend(&self) -> StateBackend {
        self.backend
    }

    /// The cell's one declaration: `N`, and on Postgres the state server its state lives on.
    pub fn needs<N: Needs>(&self) -> N::Held {
        match self.backend {
            StateBackend::Sqlite => needs::<N>(),
            StateBackend::Postgres => needs::<(N, PostgresState)>().0,
        }
    }

    /// [`StateCell::needs`] of a body that takes its engine as a value: the engine's primary source comes first.
    pub fn needs_source<N: Needs>(&self, engine: SourceType) -> N::Held {
        match self.backend {
            StateBackend::Sqlite => needs_source::<N>(engine),
            StateBackend::Postgres => needs_source::<(N, PostgresState)>(engine).0,
        }
    }

    /// The `RIVET_STATE_URL` the cell's runs and reads use: empty pins SQLite whatever the gate grades, a Postgres cell gets a schema nobody else reads, already migrated.
    pub fn url(&self) -> String {
        match self.backend {
            StateBackend::Sqlite => String::new(),
            StateBackend::Postgres => self.schema.get_or_init(migrated_schema).url(),
        }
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

/// A fresh schema on the state server, migrated.
fn migrated_schema() -> ScratchStateSchema {
    let schema = ScratchStateSchema::new("cell");
    rivet::state::StateStore::open_at_ref(&rivet::state::StateRef::Postgres(schema.url().into()))
        .expect("migrate the cell's state schema");
    schema
}

impl Drop for StateCell {
    /// A Postgres cell that ends with no run row in its own schema ran on some other state.
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        let schema = match self.backend {
            StateBackend::Sqlite => return,
            StateBackend::Postgres => self.schema.get(),
        };
        let schema = schema.expect("the Postgres cell never asked for the state it owns");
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

/// The one generator: the state axis (`fn body`), the engine table with its runner rows, and the cells of each phase.
macro_rules! cells {
    (fn $body:ident) => {
        pub mod $body {
            use $crate::common::cells;
            use super::$body;

            cells!(@backends $body; sqlite: Sqlite; postgres: Postgres;);
        }
    };
    (@backends $body:ident; $($label:ident: $variant:ident;)+) => {
        const _: fn($crate::common::StateBackend) = |b| match b {
            $($crate::common::StateBackend::$variant => {})+
        };
        $(
            const _: () = assert!(
                $crate::common::same(stringify!($label), $crate::common::StateBackend::$variant.label()),
                "a cell's name is its backend's label"
            );
            cells!(@leaf $label, "live: requires docker compose stand", {
                $body(&$crate::common::StateCell::new($crate::common::StateBackend::$variant))
            });
        )+
    };
    (@leaf $name:ident, $why:literal, $call:block) => {
        #[test]
        #[ignore = $why]
        fn $name() $call
    };
    (body: $body:ident; $($(#[cfg($($gate:tt)*)])? $kind:ident => $why:literal [$($test:ident: $row:ident),+ $(,)?];)+) => {
        /// The engines of the runner axis.
        const KINDS: &[::rivet::config::SourceType] = &[$(::rivet::config::SourceType::$kind),+];

        /// The runners that drive `kind`.
        fn runners_of(kind: ::rivet::config::SourceType) -> &'static [&'static str] {
            match kind {
                $(::rivet::config::SourceType::$kind => &[$(stringify!($test)),+],)+
            }
        }

        /// The product runners the engine's adapters drive.
        fn kinds_of(kind: ::rivet::config::SourceType) -> Vec<::rivet::pipeline::BatchRunner> {
            match kind {
                $(::rivet::config::SourceType::$kind => {
                    #[allow(unused_mut)]
                    let mut out = Vec::new();
                    $(#[cfg($($gate)*)])?
                    out.extend([$($row.kind),+]);
                    out
                })+
            }
        }

        /// Whether this build compiles the engine's runners.
        fn is_built(kind: ::rivet::config::SourceType) -> bool {
            match kind {
                $(::rivet::config::SourceType::$kind => $(cfg!($($gate)*) &&)? true,)+
            }
        }

        ::rivet_core::for_each_unit_phase!(cells, $body, {
            $($(#[cfg($($gate)*)])? $kind => $why [$($test: $row),+];)+
        });
    };
    ([$body:ident $runners:tt] $($(#[doc = $doc:literal])* $variant:ident => $hook:ident, parks: $parks:literal;)+) => {
        $(
            pub mod $hook {
                use $crate::common::cells;
                use super::$body;

                cells!(@runners $body $variant $runners);
            }
        )+

        /// Every `(phase, runner)` cell the unfolding generated.
        fn all_cells() -> Vec<(::rivet_scenarios::UnitPhase, &'static str)> {
            let mut out = Vec::new();
            $( out.extend($hook::cells().into_iter().map(|r| (::rivet_scenarios::UnitPhase::$variant, r))); )+
            out
        }
    };
    (@runners $body:ident $variant:ident {$($(#[cfg($($gate:tt)*)])? $kind:ident => $why:literal [$($test:ident: $row:ident),+ $(,)?];)+}) => {
        /// The runners of this phase's built cells.
        pub fn cells() -> Vec<&'static str> {
            let mut out = Vec::new();
            $(
                $(#[cfg($($gate)*)])?
                out.extend([$(stringify!($test)),+]);
            )+
            out
        }

        $(
            $(#[cfg($($gate)*)])?
            cells!(@tests $body $variant, $kind, $why [$($test: $row),+]);
        )+
    };
    (@tests $body:ident $variant:ident, $kind:ident, $why:literal [$($test:ident: $row:ident),+]) => {
        $(
            const _: () = assert!(
                $crate::common::same(stringify!($test), super::$row.name),
                "a cell's test name is its runner's ledger key"
            );

            cells!(@leaf $test, $why, {
                $body(&super::$row, ::rivet_scenarios::UnitPhase::$variant, ::rivet::config::SourceType::$kind)
            });
        )+
    };
}

pub(crate) use cells;
pub(crate) use cells as state_cells;

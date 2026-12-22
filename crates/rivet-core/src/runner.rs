//! The crash points of the unit order and the batch runners: the two axes the dispatch, the crash cells and the ledgers read.

/// The one table of crash points of the unit order, handed to `$callback` with `$carry` as `[$carry] <rows>`; the enum, its `ALL`, its hooks and the crash cells all unfold from it.
#[doc(hidden)]
#[macro_export]
macro_rules! for_each_unit_phase {
    ($callback:ident $(, $carry:tt)*) => {
        $callback! {
            [$($carry)*]
            /// The source stream is drained and the writer is not finished.
            SourceRead => after_source_read, parks: true;
            /// A part is durable at the destination and not yet in the manifest.
            FileWrite => after_file_write, parks: false;
            /// The part is in the manifest and the cursor is not advanced.
            ManifestUpdate => after_manifest_update, parks: false;
            /// The cursor is advanced and the run's last metric is not written.
            CursorCommit => after_cursor_commit, parks: false;
        }
    };
}

macro_rules! define_unit_phase {
    ([] $($(#[doc = $doc:literal])* $variant:ident => $hook:ident, parks: $parks:literal;)+) => {
        /// A crash point of the unit order: variant `X` is the hook `after_<x>` of `RIVET_TEST_PANIC_AT`.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum UnitPhase {
            $($(#[doc = $doc])* $variant),+
        }

        impl UnitPhase {
            /// Every phase, in table order; the crash cells unfold this list.
            pub const ALL: &'static [UnitPhase] = &[$(UnitPhase::$variant),+];

            /// The `RIVET_TEST_PANIC_AT` hook of this phase.
            pub const fn hook(self) -> &'static str {
                match self {
                    $(UnitPhase::$variant => stringify!($hook)),+
                }
            }

            /// Whether a run can be parked here by `RIVET_TEST_BLOCK_AT`.
            pub const fn blocks(self) -> bool {
                match self {
                    $(UnitPhase::$variant => $parks),+
                }
            }
        }
    };
}

for_each_unit_phase!(define_unit_phase);

macro_rules! define_batch_runner {
    ($($(#[doc = $doc:literal])* $variant:ident => $label:literal;)+) => {
        /// A batch runner of the product: the arm the dispatch takes for a plan, and the axis the crash cells and the ledgers read.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum BatchRunner {
            $($(#[doc = $doc])* $variant),+
        }

        impl BatchRunner {
            /// Every runner the dispatch can take, in table order.
            pub const ALL: &'static [BatchRunner] = &[$(BatchRunner::$variant),+];

            /// The name a cell module, a ledger key and a ledger column carry for this runner.
            pub const fn label(self) -> &'static str {
                match self {
                    $(BatchRunner::$variant => $label),+
                }
            }
        }
    };
}

define_batch_runner! {
    /// One unit for the whole run: a full, incremental or time-window export.
    Single => "single";
    /// Key-range chunks, one after another.
    ChunkedSequential => "chunked_sequential";
    /// Key-range chunks across `parallel` workers.
    ChunkedParallel => "chunked_parallel";
    /// Key-range chunks one after another, with a checkpoint a rerun resumes from.
    ChunkedSequentialCheckpoint => "chunked_sequential_checkpoint";
    /// Key-range chunks across `parallel` workers, with a checkpoint a rerun resumes from.
    ChunkedParallelCheckpoint => "chunked_parallel_checkpoint";
    /// Keyset (seek) pages, one after another.
    KeysetSequential => "keyset_sequential";
    /// Keyset pages across `parallel` key-range workers on a SQL engine.
    KeysetParallel => "keyset_parallel";
    /// Keyset pages across `parallel` `_id`-range workers on MongoDB.
    MongoParallel => "mongo_parallel";
}

impl BatchRunner {
    /// Whether the crash-point cells of `resilience_batch_crash` grade this runner; the others are graded by their own recovery cells.
    pub const fn has_crash_cells(self) -> bool {
        match self {
            BatchRunner::Single
            | BatchRunner::ChunkedSequential
            | BatchRunner::ChunkedParallel
            | BatchRunner::KeysetSequential => true,
            BatchRunner::ChunkedSequentialCheckpoint
            | BatchRunner::ChunkedParallelCheckpoint
            | BatchRunner::KeysetParallel
            | BatchRunner::MongoParallel => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn every_phase_is_listed_once_and_its_hook_is_after_its_snake_case_name() {
        let names: Vec<String> = UnitPhase::ALL.iter().map(|p| format!("{p:?}")).collect();
        let distinct: BTreeSet<&String> = names.iter().collect();
        assert_eq!(
            distinct.len(),
            names.len(),
            "no phase is listed twice: {names:?}"
        );
        for (phase, name) in UnitPhase::ALL.iter().zip(&names) {
            let mut snake = String::new();
            for (i, ch) in name.chars().enumerate() {
                if ch.is_ascii_uppercase() && i > 0 {
                    snake.push('_');
                }
                snake.push(ch.to_ascii_lowercase());
            }
            assert_eq!(phase.hook(), format!("after_{snake}"), "{name}");
        }
    }

    #[test]
    fn every_runner_is_listed_once_under_its_own_label() {
        let labels: BTreeSet<&str> = BatchRunner::ALL.iter().map(|r| r.label()).collect();
        assert_eq!(labels.len(), BatchRunner::ALL.len(), "{labels:?}");
        assert_eq!(
            BatchRunner::ALL.first().map(|r| r.label()),
            Some("single"),
            "the single runner leads the list"
        );
    }

    #[test]
    fn only_the_runners_the_crash_cells_drive_have_crash_cells() {
        let with: Vec<&str> = BatchRunner::ALL
            .iter()
            .filter(|r| r.has_crash_cells())
            .map(|r| r.label())
            .collect();
        assert_eq!(
            with,
            [
                "single",
                "chunked_sequential",
                "chunked_parallel",
                "keyset_sequential"
            ]
        );
    }
}

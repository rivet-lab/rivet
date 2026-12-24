//! The columns of the CSV matrix: what a text writer can break in a value it is given (ADR-0042, decision 1: a harness axis).

/// What a CSV file must hold of every value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CsvPromise {
    NoSilentLoss,
    NoCorruptionOnEscape,
}

/// The file of the tests that write a column of every common kind.
pub const KINDS_FILE: &str = "crates/rivet-delivery/src/format/csv_kinds.rs";

impl CsvPromise {
    /// Every promise, in column order.
    pub const ALL: [Self; 2] = [Self::NoSilentLoss, Self::NoCorruptionOnEscape];

    /// The promise's name in docs/csv-fidelity-matrix.yaml.
    pub const fn label(self) -> &'static str {
        match self {
            Self::NoSilentLoss => "no_silent_loss",
            Self::NoCorruptionOnEscape => "no_corruption_on_escape",
        }
    }

    /// The test that writes a column of every common kind and grades the promise.
    pub const fn kinds_test(self) -> &'static str {
        match self {
            Self::NoSilentLoss => {
                "a_value_of_every_common_kind_is_its_exact_text_and_a_null_the_bare_empty_field"
            }
            Self::NoCorruptionOnEscape => {
                "a_value_of_every_common_kind_leaves_its_neighbours_in_place"
            }
        }
    }
}

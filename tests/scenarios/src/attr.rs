//! The scenario attribute: one registry of the rows of every scenario-sourced matrix (design rule 18, second source). A body declares its matrix, row id and axis here once; `docs/<matrix>-matrix.yaml` is generated from it by `dev/pytools/scenario_matrix.py`.
//!
//! Adding a matrix: add a `Matrix` variant (its `file()` and `columns()`), an `Axis` variant when its columns are an enum, a `Bodies` variant giving the test fn of each column of that enum, and rows in `define_scenarios!`.

use rivet::config::DestinationType;

macro_rules! define_matrix {
    ($($variant:ident => $slug:literal;)+) => {
        /// A matrix whose rows are scenario bodies.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        pub enum Matrix {
            $($variant),+
        }

        impl Matrix {
            /// Every matrix, in report order.
            pub const ALL: &'static [Matrix] = &[$(Matrix::$variant),+];

            /// The matrix's name in the generator's input and in its file name.
            pub const fn slug(self) -> &'static str {
                match self {
                    $(Matrix::$variant => $slug),+
                }
            }
        }
    };
}

define_matrix! {
    Destination => "destination";
}

/// What a row varies over: nothing (the body runs once) or the columns of a product enum.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Axis {
    Once,
    Destination,
}

impl Axis {
    /// The generator's name for the shape: a row that runs once, or a row with a cell per column.
    pub const fn kind(self) -> &'static str {
        match self {
            Axis::Once => "once",
            Axis::Destination => "columns",
        }
    }

    /// The column labels the axis reads from its enum's `ALL`; none for a row that runs once.
    pub fn columns(self) -> Vec<&'static str> {
        match self {
            Axis::Once => Vec::new(),
            Axis::Destination => DestinationType::ALL.iter().map(|d| d.label()).collect(),
        }
    }
}

/// The matrix's column enum name and labels, as its file declares them.
pub fn matrix_columns(matrix: Matrix) -> (&'static str, Vec<&'static str>) {
    match matrix {
        Matrix::Destination => ("DestinationType", Axis::Destination.columns()),
    }
}

/// The test fns that grade a row: one body that runs once, or the body each column of the axis has.
#[derive(Clone, Copy)]
pub enum Bodies {
    Once(&'static str),
    Destination(fn(DestinationType) -> Option<&'static str>),
}

/// One cell of a generated row: its column label (none for a row that runs once) and the test fn that grades it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cell {
    pub column: Option<&'static str>,
    pub test: &'static str,
}

/// A row whose declaration the generator cannot turn into cells.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    /// The bodies are not the shape the row's axis declares.
    Shape(&'static str),
    /// A column with no body and no product answer that refuses it: the cell would be a hand `na`.
    Unanswered(&'static str, &'static str),
}

/// What a scenario row declares: its matrix, id, prose, axis and bodies.
#[derive(Clone, Copy)]
pub struct Decl {
    pub matrix: Matrix,
    pub id: &'static str,
    pub what: &'static str,
    pub axis: Axis,
    pub bodies: Bodies,
}

impl Decl {
    /// The row's cells: one for a row that runs once, else one per column of the axis; a column without a body is an error until a product answer can refuse it.
    pub fn cells(&self) -> Result<Vec<Cell>, Refused> {
        match (self.axis, self.bodies) {
            (Axis::Once, Bodies::Once(test)) => Ok(vec![Cell { column: None, test }]),
            (Axis::Destination, Bodies::Destination(body)) => DestinationType::ALL
                .iter()
                .map(|d| {
                    let test = body(*d).ok_or(Refused::Unanswered(self.id, d.label()))?;
                    Ok(Cell {
                        column: Some(d.label()),
                        test,
                    })
                })
                .collect(),
            (Axis::Once, Bodies::Destination(_)) | (Axis::Destination, Bodies::Once(_)) => {
                Err(Refused::Shape(self.id))
            }
        }
    }
}

macro_rules! define_scenarios {
    ($($variant:ident => {
        matrix: $matrix:ident,
        id: $id:literal,
        what: $what:literal,
        axis: $axis:ident,
        bodies: $bodies:expr $(,)?
    };)+) => {
        /// One scenario row: the registry of every scenario-sourced matrix.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Scenario {
            $($variant),+
        }

        impl Scenario {
            /// Every row of every matrix, in report order.
            pub const ALL: &'static [Scenario] = &[$(Scenario::$variant),+];

            /// What the row declares.
            pub const fn decl(self) -> Decl {
                match self {
                    $(Scenario::$variant => Decl {
                        matrix: Matrix::$matrix,
                        id: $id,
                        what: $what,
                        axis: Axis::$axis,
                        bodies: $bodies,
                    }),+
                }
            }
        }
    };
}

define_scenarios! {
    PrefixNoTrailingSlashNormalized => {
        matrix: Destination,
        id: "prefix_no_trailing_slash_normalized",
        what: "dogfood B (MEDIUM): a cloud prefix WITHOUT a trailing slash must not jam the part name onto it (`exports/mydata` + `orders.parquet` -> `exports/mydataorders.parquet`); normalize_prefix adds the slash at construction, and the three cloud backends share the one CloudDestination path, so one unit test covers all. Live-verified on real GCS.",
        axis: Once,
        bodies: Bodies::Once("normalize_prefix_appends_a_trailing_slash_only_when_needed"),
    };
    RowCountParityAcrossBackends => {
        matrix: Destination,
        id: "row_count_parity_across_backends",
        what: "the SAME export to local vs S3 vs GCS yields IDENTICAL row counts: one body compares the backends against each other, an independent cross-backend oracle (the fake-gcs count == real-GCS count == source via a DuckDB re-read).",
        axis: Once,
        bodies: Bodies::Once("destination_parity_row_counts_match_across_local_s3_gcs"),
    };
    ValidateVerdictIsAdvisoryNotARunGate => {
        matrix: Destination,
        id: "validate_verdict_is_advisory_not_a_run_gate",
        what: "dogfood A (design, ADR-0001 I7 MFN): `run --validate` populates the report/metrics verdict but is NON-fatal; the HARD gate is the standalone `rivet validate` command (exit 3) and `--reconcile`. Destination-agnostic: the verdict path is the same for every backend, so the body runs once.",
        axis: Once,
        bodies: Bodies::Once("roast_metric_validated_matches_final_summary_verdict"),
    };
}

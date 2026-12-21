//! The scenario registry: one declaration per matrix row, its body a Rust path (design rule 18, second source).

use rivet::config::DestinationType;

macro_rules! define_matrix {
    ($($variant:ident => { slug: $slug:literal, header: $header:literal };)+) => {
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

            /// The comment block that opens the matrix file.
            pub const fn header(self) -> &'static str {
                match self {
                    $(Matrix::$variant => $header),+
                }
            }
        }
    };
}

define_matrix! {
    Destination => {
        slug: "destination",
        header: "# Destination-backend correctness matrix: one row per scenario body that grades the destination dimension.\n# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`\n# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).\n#\n# Columns = `DestinationType::ALL`. A row that runs once says so in its declaration and carries one `cell:`.\n\n"
    };
}

/// What a row varies over, read off its body: nothing, or the columns of a product enum.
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

    /// The columns the axis reads from its enum's `ALL`; none for a row that runs once.
    pub fn columns(self) -> Vec<DestinationType> {
        match self {
            Axis::Once => Vec::new(),
            Axis::Destination => DestinationType::ALL.to_vec(),
        }
    }
}

/// The matrix's column enum name and its columns, as its file declares them.
pub fn matrix_columns(matrix: Matrix) -> (&'static str, Vec<DestinationType>) {
    match matrix {
        Matrix::Destination => ("DestinationType", Axis::Destination.columns()),
    }
}

/// A body in a crate that cannot depend on this one: its source file and its test fn, found by name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct External {
    pub file: &'static str,
    pub test: &'static str,
}

/// The body of a row; its variant is the row's axis, so a per-column body on a row that runs once is not writable.
#[derive(Clone, Copy)]
pub enum Body {
    Once(fn()),
    Destination(fn(DestinationType)),
    External(External),
}

/// The outcome of running one cell of a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ran {
    Ran,
    NoSuchCell,
}

impl Body {
    /// The axis the body's variant declares.
    pub const fn axis(self) -> Axis {
        match self {
            Body::Once(_) | Body::External(_) => Axis::Once,
            Body::Destination(_) => Axis::Destination,
        }
    }

    /// Run the body for `column`; a column the axis does not have, or a body that lives elsewhere, runs nothing.
    pub fn run(self, column: Option<DestinationType>) -> Ran {
        match (self, column) {
            (Body::Once(body), None) => {
                body();
                Ran::Ran
            }
            (Body::Destination(body), Some(d)) => {
                body(d);
                Ran::Ran
            }
            (Body::Once(_) | Body::Destination(_) | Body::External(_), _) => Ran::NoSuchCell,
        }
    }
}

/// One cell of a generated row: its column (none for a row that runs once) and the test fn that grades it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cell {
    pub column: Option<DestinationType>,
    pub test: String,
    pub wrapped: bool,
}

/// What a scenario row declares: its matrix, id, prose and body.
#[derive(Clone, Copy)]
pub struct Decl {
    pub matrix: Matrix,
    pub id: &'static str,
    pub what: &'static str,
    pub body: Body,
}

impl Decl {
    /// The row's cells: one for a row that runs once, else one per column of the axis; no product answer refuses a column yet.
    pub fn cells(&self) -> Vec<Cell> {
        match self.body {
            Body::External(e) => vec![Cell {
                column: None,
                test: e.test.to_string(),
                wrapped: false,
            }],
            Body::Once(_) => vec![Cell {
                column: None,
                test: self.id.to_string(),
                wrapped: true,
            }],
            Body::Destination(_) => self
                .body
                .axis()
                .columns()
                .into_iter()
                .map(|d| Cell {
                    column: Some(d),
                    test: format!("{}_on_{}", self.id, d.label()),
                    wrapped: true,
                })
                .collect(),
        }
    }

    /// Run one cell the way its generated wrapper does, and fail when the row has no such cell.
    pub fn run_cell(&self, column: Option<DestinationType>) {
        assert_eq!(self.body.run(column), Ran::Ran, "{}: no such cell", self.id);
    }
}

macro_rules! define_scenarios {
    ($($variant:ident => {
        matrix: $matrix:ident,
        id: $id:literal,
        what: $what:literal,
        body: $body:expr $(,)?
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
                        body: $body,
                    }),+
                }
            }

            /// Run one cell of the row, as its generated wrapper does.
            pub fn run_cell(self, column: Option<DestinationType>) {
                self.decl().run_cell(column);
            }
        }
    };
}

define_scenarios! {
    PrefixNoTrailingSlashNormalized => {
        matrix: Destination,
        id: "prefix_no_trailing_slash_normalized",
        what: "dogfood B (MEDIUM): a cloud prefix WITHOUT a trailing slash must not jam the part name onto it (`exports/mydata` + `orders.parquet` -> `exports/mydataorders.parquet`); normalize_prefix adds the slash at construction, and the three cloud backends share the one CloudDestination path, so one unit test covers all. Live-verified on real GCS.",
        body: Body::External(External {
            file: "crates/rivet-delivery/src/destination/cloud.rs",
            test: "normalize_prefix_appends_a_trailing_slash_only_when_needed",
        }),
    };
    RowCountParityAcrossBackends => {
        matrix: Destination,
        id: "row_count_parity_across_backends",
        what: "the SAME export to local vs S3 vs GCS yields IDENTICAL row counts: one body compares the backends against each other, an independent cross-backend oracle (the fake-gcs count == real-GCS count == source via a DuckDB re-read).",
        body: Body::External(External {
            file: "tests/live/live_destination_parity.rs",
            test: "destination_parity_row_counts_match_across_local_s3_gcs",
        }),
    };
    ValidateVerdictIsAdvisoryNotARunGate => {
        matrix: Destination,
        id: "validate_verdict_is_advisory_not_a_run_gate",
        what: "dogfood A (design, ADR-0001 I7 MFN): `run --validate` populates the report/metrics verdict but is NON-fatal; the HARD gate is the standalone `rivet validate` command (exit 3) and `--reconcile`. Destination-agnostic: the verdict path is the same for every backend, so the body runs once.",
        body: Body::External(External {
            file: "tests/live/roast_metric_validated_ordering.rs",
            test: "roast_metric_validated_matches_final_summary_verdict",
        }),
    };
}

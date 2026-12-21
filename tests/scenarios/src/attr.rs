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
    FullExportRoundTripsGcsMysql => {
        matrix: Destination,
        id: "full_export_round_trips_and_reads_back_gcs_mysql",
        what: "an export LANDS at the destination and reads back COMPLETE (content, not just object presence) on the GCS emulator over mysql, read back via the store's own list/get, an independent oracle.",
        body: Body::External(External {
            file: "tests/live/chunking_stand.rs",
            test: "stand_dest_gcs_mysql",
        }),
    };
    FullExportRoundTripsS3Mysql => {
        matrix: Destination,
        id: "full_export_round_trips_and_reads_back_s3_mysql",
        what: "an export LANDS at the destination and reads back COMPLETE (content, not just object presence) on the S3 emulator over mysql, read back via the store's own list/get, an independent oracle.",
        body: Body::External(External {
            file: "tests/live/chunking_stand.rs",
            test: "stand_dest_s3_mysql",
        }),
    };
    FullExportRoundTripsAzureMysql => {
        matrix: Destination,
        id: "full_export_round_trips_and_reads_back_azure_mysql",
        what: "an export LANDS at the destination and reads back COMPLETE on the Azure emulator over mysql: the account/key/endpoint config shape, the blob naming, and a read-back that downloads every blob and sums rows (the same reader as live_azure_multipart.rs). Twin on postgres: stand_dest_azure_postgres.",
        body: Body::External(External {
            file: "tests/live/chunking_stand.rs",
            test: "stand_dest_azure_mysql",
        }),
    };
    NamedCredentialGcsFileIsNoKey => {
        matrix: Destination,
        id: "named_credential_never_falls_back_to_an_ambient_identity_gcs_file_is_no_key",
        what: "a GCS `credentials_file` the config NAMES that is no usable key (a directory, an empty or malformed file, a JSON that is no service-account, impersonated or external-account key) is `RIVET_DEST_CREDENTIALS_INVALID`, a missing file `RIVET_CONFIG_SECRET_UNSET`, both raised before any operator or network request exists, never an ambient identity. Twin config cells in crates/rivet-config/src/config/tests/credential_file.rs pin the beside-the-config anchoring.",
        body: Body::External(External {
            file: "crates/rivet-delivery/src/destination/gcs.rs",
            test: "a_named_credentials_file_that_is_no_key_is_refused_before_any_identity_is_built",
        }),
    };
    NamedCredentialS3AmbientProfile => {
        matrix: Destination,
        id: "named_credential_never_falls_back_to_an_ambient_identity_s3_ambient_profile",
        what: "a named S3 `aws_profile` that is missing, overridden by another ambient AWS_PROFILE, or holds no static keys or web-identity role is `RIVET_DEST_CREDENTIALS_INVALID` before any request; siblings in tests/s3_named_profile.rs; a named access_key_env / secret_key_env that is unset is refused by read_credential_env.",
        body: Body::External(External {
            file: "tests/s3_named_profile.rs",
            test: "an_ambient_aws_profile_that_differs_is_refused_before_any_request",
        }),
    };
    NamedCredentialAzureMissingKeyEnv => {
        matrix: Destination,
        id: "named_credential_never_falls_back_to_an_ambient_identity_azure_missing_key_env",
        what: "an Azure destination whose named `account_key_env` variable is unset is refused with an error, never an ambient identity.",
        body: Body::External(External {
            file: "crates/rivet-delivery/src/destination/azure.rs",
            test: "azure_destination_account_key_env_missing_var_errors",
        }),
    };
    OneNamedCredentialBigqueryLoad => {
        matrix: Destination,
        id: "one_named_credential_signs_every_leg_bigquery_load",
        what: "a destination that names one credential signs every leg of the run with it: the GCS files leg and the BigQuery load use the same `credentials_file` key. Twin a_named_key_beside_a_static_bigquery_token_is_refused_by_code; neighbour a_destination_with_no_named_key_loads_as_the_ambient_identity_or_the_static_token pins the unnamed destination.",
        body: Body::External(External {
            file: "src/load_tests/bigquery.rs",
            test: "a_bigquery_load_signs_with_the_destinations_named_key",
        }),
    };
    OneNamedCredentialS3ProfileBesideKeys => {
        matrix: Destination,
        id: "one_named_credential_signs_every_leg_s3_profile_beside_keys",
        what: "a named S3 `aws_profile` beside access_key_env and secret_key_env is refused by RIVET_CONFIG_DESTINATION_AUTH_INVALID before any request instead of one identity silently winning; neighbour an_s3_profile_alone_signs_with_the_profile.",
        body: Body::External(External {
            file: "tests/live/live_destination_credential.rs",
            test: "an_s3_profile_beside_env_keys_is_refused",
        }),
    };
}

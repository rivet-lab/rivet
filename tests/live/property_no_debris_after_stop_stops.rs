//! Live cells: the stops that leave a staged file or a published part behind are graded on every engine, each cell free of debris.

use crate::common::*;
use crate::property_no_debris_after_stop::{Src, run_cells};
use crate::property_no_debris_after_stop_axes as axes;
use std::path::Path;

/// The stops that leave a staged file (every shape) or a published part of a `mode: full` run behind: shape label, hook, stop.
const DEBRIS_STOPS: [(&str, &str, &str); 7] = [
    ("full", "before_commit_rename", "sigkill"),
    ("full", "before_commit_rename", "sigterm"),
    ("full", "after_file_write", "fault"),
    ("full", "after_manifest_update", "fault"),
    ("incremental", "before_commit_rename", "sigkill"),
    ("range", "before_commit_rename", "sigkill"),
    ("keyset", "before_commit_rename", "sigkill"),
];

/// The [`DEBRIS_STOPS`] keys of `engine`: a MongoDB export has the one `mongo_full` shape.
fn debris_stop_keys(name: &str) -> Vec<String> {
    DEBRIS_STOPS
        .iter()
        .filter(|(shape, ..)| name != "mongo" || *shape == "full")
        .map(|(shape, hook, stop)| {
            let shape = if name == "mongo" { "mongo_full" } else { shape };
            format!("{name}/{shape}/{hook}/{stop}")
        })
        .collect()
}

/// The [`DEBRIS_STOPS`] cells of `engine`, each of which must exist, be graded, and be free of debris.
fn debris_stops(src: Src, name: &str) {
    src.alive();
    let keys = debris_stop_keys(name);
    let all = axes::cells(Path::new(env!("CARGO_MANIFEST_DIR")), &[name.to_string()]);
    for key in &keys {
        let cell = all.iter().find(|c| &c.key() == key);
        assert!(
            cell.is_some_and(|c| c.not_graded().is_none()),
            "the debris stop {key} is not a graded cell of this matrix"
        );
    }
    run_cells(src, name, false, &|key| keys.iter().any(|k| k == key));
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_stopped_export_leaves_no_debris_and_an_equal_rerun_postgres() {
    debris_stops(Src::Sql(SqlEngine::Pg), "pg");
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_stopped_export_leaves_no_debris_and_an_equal_rerun_mysql() {
    debris_stops(Src::Sql(SqlEngine::Mysql), "mysql");
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_stopped_export_leaves_no_debris_and_an_equal_rerun_mssql() {
    debris_stops(Src::Sql(SqlEngine::Mssql), "mssql");
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_stopped_export_leaves_no_debris_and_an_equal_rerun_oracle() {
    debris_stops(Src::Sql(SqlEngine::Oracle), "oracle");
}

#[test]
#[ignore = "live: requires docker compose mongo"]
fn a_stopped_export_leaves_no_debris_and_an_equal_rerun_mongo() {
    debris_stops(Src::Mongo, "mongo");
}

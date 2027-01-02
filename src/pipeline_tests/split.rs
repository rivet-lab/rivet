//! A split graded over the engine that reads its relation.

use crate::config::Config;
use crate::pipeline::split::probe_and_synthesize;

/// A split over a relation the source does not hold is refused as SOURCE_TABLE_NOT_FOUND rather than realizing no split.
#[test]
fn a_split_over_a_missing_relation_is_not_found() {
    use rivet_source_pg::facade::connect::postgres::wire_recorder::{Answer, answering_server};
    let (url, _queries) = answering_server(Answer::Error("42P01"));
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config::from_yaml(&format!(
        "source:\n  type: postgres\n  url: {url}\nexports:\n\
         \x20 - name: orders\n    table: orders\n    mode: chunked\n    chunk_by_key: id\n\
         \x20   format: parquet\n    destination: {{ type: local, path: ./out }}\n"
    ))
    .unwrap();
    let err = probe_and_synthesize(
        &crate::engines::sessions(),
        &cfg,
        &cfg.exports[0],
        dir.path(),
        2,
    )
    .unwrap_err();
    assert_eq!(
        crate::error::code_of(&err).map(|c| c.id),
        Some("RIVET_SOURCE_TABLE_NOT_FOUND"),
        "{err:#}"
    );
}

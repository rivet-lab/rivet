//! An export switched from every mode class to every other one, and `--resume` over every state of a prefix (docs/mode-transition-matrix.yaml).

use crate::common::need::*;
use crate::common::*;
use rivet::config::SourceType;
use rivet::error::codes;
use rivet::pipeline::for_tests::{ModeClass as Class, VerdictKind};
use rivet_scenarios::transition::{Outcome, Resumed, Switch, classes, resumed};
use std::ops::RangeInclusive;

/// A table with a stream, an export over it that takes one class after another, and the prefix it delivers to.
struct Export {
    kind: SourceType,
    scn: CdcScenario,
    stream: Vec<String>,
    dest: Stages,
}

impl Export {
    /// An export of `kind` over the ids 1..=10.
    fn new(kind: SourceType) -> Self {
        let dest = Stages::fresh();
        let mut scn = CdcScenario::seeded_unsettled(kind, "mode_switch", 10, &|rig, _| {
            rig.dest_path(dest.path().to_path_buf())
        });
        let stream = scn.rig.take_cdc_lines();
        Self {
            kind,
            scn,
            stream,
            dest,
        }
    }

    /// The ids the prefix gained since the last call, in order, each as often as it was written.
    fn added(&self) -> Vec<i64> {
        ids_of(&read_all_parts(self.dest.added().path()), self.scn.pk())
    }

    /// Edit the config so that the export is of `class`.
    fn become_class(&mut self, class: Class) {
        become_class(&mut self.scn, self.kind, &self.stream, class, 4);
    }

    /// Insert the rows `ids`, each on its own.
    fn insert(&mut self, ids: RangeInclusive<i64>) {
        ids.for_each(|id| self.scn.insert(id));
    }

    /// Run the export as a stream, once its source shows every change made.
    fn stream(&self) {
        self.scn.settle();
        self.scn.rig.run_ok();
    }

    /// Point the export at an empty prefix of its own.
    fn own_prefix(&mut self) {
        self.dest = Stages::fresh();
        let path = self.dest.path().to_path_buf();
        self.scn.rig.rebuilt(|rig| rig.dest_path(path));
    }

    /// `argv` is refused as `want` twice and writes nothing.
    fn refuses_twice(&self, argv: &[&str], want: Refused<'_>) {
        for _ in 0..2 {
            assert_refused(&self.scn.rig.cli(argv), want);
        }
        assert!(self.added().is_empty(), "a refusal writes no row");
    }

    /// The export of a change stream delivers row `id`, added now, and nothing else.
    fn streams_on(&mut self, id: i64) {
        self.insert(id..=id);
        self.stream();
        assert_eq!(self.added(), [id], "the stream goes on");
    }

    /// A finished run of `class` over the ids 1..=10, and for a stream a second one that delivers 11; the ids delivered.
    fn finished(&mut self, class: Class) -> Vec<i64> {
        if class != Class::Cdc {
            self.scn.rig.run_ok();
            return self.added();
        }
        self.stream();
        self.added();
        self.streams_on(11);
        vec![11]
    }
}

/// Edit the config of `scn` so that its export is of `class`, a stream with the `cdc:` lines `stream`, a paged read with `page` rows a page.
pub(crate) fn become_class(
    scn: &mut CdcScenario,
    kind: SourceType,
    stream: &[String],
    class: Class,
    page: i64,
) {
    let key = scn.pk();
    let by_key = format!("chunk_by_key: {key}");
    let size = format!("chunk_size: {page}");
    let paged = [by_key.as_str(), size.as_str()];
    let cursor = format!("cursor_column: {key}");
    let document = kind == SourceType::Mongo;
    scn.rig.take_cdc_lines();
    scn.rig.rebuilt(|rig| match class {
        Class::Snapshot => rig.without_mongo_options().restage("full", &[]),
        Class::UncheckpointedPaging => rig.restage("chunked", &paged),
        Class::CheckpointedPaging => {
            rig.restage("chunked", &[paged[0], paged[1], "chunk_checkpoint: true"])
        }
        Class::Cursor if document => rig
            .mongo(&format!("page_size: {page}, resume: true"))
            .restage("full", &[]),
        Class::Cursor => rig.restage("incremental", &[cursor.as_str()]),
        Class::Cdc => stream
            .iter()
            .fold(rig.without_mongo_options().restage("cdc", &[]), |r, l| {
                r.cdc(l)
            }),
        Class::SplitUnit => unreachable!("no config names a unit of a split plan"),
    });
}

/// The key column of `batches`, in order.
fn ids_of(batches: &[arrow::record_batch::RecordBatch], key: &str) -> Vec<i64> {
    use arrow::array::AsArray as _;
    use arrow::datatypes::{DataType, Int64Type};
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let col = b.column_by_name(key).expect("the key column");
            let col = arrow::compute::cast(col, &DataType::Int64).expect("an integer key");
            col.as_primitive::<Int64Type>().values().to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// An export of `kind` run in the first class of `switch`, then in the second under the same name, state and prefix.
fn a_switch_of_mode_class(kind: SourceType, switch: Switch) {
    needs_stream::<()>(kind);
    let mut export = Export::new(kind);
    export.become_class(switch.from);
    let before = export.finished(switch.from);
    let last = *before.last().expect("the first class delivered rows");
    export.insert(last + 1..=13);
    export.become_class(switch.to);
    match switch.outcome() {
        Outcome::FullPass => {
            export.scn.rig.run_ok();
            assert_eq!(export.added(), Vec::from_iter(1..=13), "a full pass");
        }
        Outcome::Continues => {
            export.scn.rig.run_ok();
            assert_eq!(export.added(), Vec::from_iter(last + 1..=13), "the rest");
        }
        Outcome::Refused => {
            let want = Refused::by_code(codes::DEST_PREFIX_MODE_MISMATCH.id, 5);
            export.refuses_twice(&["run"], want);
            export.own_prefix();
            export.stream();
            let first = export.added();
            if switch.to == Class::Cdc {
                export.streams_on(14);
            } else {
                assert_eq!(first, Vec::from_iter(1..=13), "over its own prefix");
            }
        }
    }
}

/// The kill that leaves a run of `class` in the middle of its delivery.
fn mid_run(class: Class) -> &'static str {
    match class {
        Class::Cdc => "cdc_before_manifest",
        Class::CheckpointedPaging => "after_keyset_page:0",
        Class::Snapshot | Class::UncheckpointedPaging | Class::Cursor | Class::SplitUnit => {
            "after_file_write"
        }
    }
}

/// The manifest at `path` with `edit` applied.
fn edit_manifest(path: &std::path::Path, edit: impl FnOnce(&mut serde_json::Value)) {
    let text = std::fs::read(path).expect("the run's manifest");
    let mut manifest = serde_json::from_slice(&text).expect("the manifest is JSON");
    edit(&mut manifest);
    std::fs::write(path, manifest.to_string()).expect("write the manifest");
}

impl Export {
    /// Leave the prefix of an export of `class` in the state `verdict` names; the ids delivered on the way.
    fn leave(&mut self, verdict: VerdictKind, class: Class) -> Vec<i64> {
        let dir = self.dest.path().to_path_buf();
        let manifest = dir.join("manifest.json");
        let other = if class == Class::Cdc { "batch" } else { "cdc" };
        let first = match verdict {
            VerdictKind::Absent | VerdictKind::Untracked => vec![],
            VerdictKind::Partial => self.killed(class),
            VerdictKind::NotInspectable => self.only_changes(class),
            VerdictKind::Complete
            | VerdictKind::CompleteGone
            | VerdictKind::Lost
            | VerdictKind::ForeignMode
            | VerdictKind::ForeignExport
            | VerdictKind::Unreadable => self.finished(class),
        };
        match verdict {
            VerdictKind::Absent | VerdictKind::Partial | VerdictKind::Complete => {}
            VerdictKind::Untracked => std::fs::write(dir.join(STRAY), "x").expect("a stray file"),
            VerdictKind::CompleteGone => {
                let mut parts = files_with_extension(&dir, "parquet");
                if class == Class::Cursor {
                    self.insert(11..=11);
                    self.scn.rig.run_ok();
                    self.added();
                    parts = files_with_extension(&dir, "parquet");
                } else {
                    parts.truncate(1);
                }
                for part in &parts {
                    std::fs::remove_file(part).expect("remove a part");
                }
            }
            VerdictKind::Lost => files_under(&dir)
                .iter()
                .filter(|f| f.extension().is_none_or(|e| e != "parquet"))
                .for_each(|f| std::fs::remove_file(f).expect("remove a record")),
            VerdictKind::ForeignMode => edit_manifest(&manifest, |m| m["mode"] = other.into()),
            VerdictKind::ForeignExport => edit_manifest(&manifest, |m| {
                m["export_family"] = "other".into();
                m["export_name"] = "other".into();
            }),
            VerdictKind::Unreadable => std::fs::write(&manifest, "{").expect("cut the manifest"),
            VerdictKind::NotInspectable => self.scn.rig.rebuilt(|rig| rig.dest_stdout()),
        }
        first
    }

    /// A run of `class` killed in the middle of its delivery, a stream's over row 11; the ids it left.
    fn killed(&mut self, class: Class) -> Vec<i64> {
        if class == Class::Cdc {
            self.stream();
            self.added();
            self.insert(11..=11);
            self.scn.settle();
        }
        let env = [("RIVET_TEST_PANIC_AT", mid_run(class))];
        let out = self.scn.rig.run_args_env(&[], &env);
        assert_eq!(out.status.code(), Some(101), "the kill was reached");
        let left = self.added();
        assert!(!left.is_empty(), "the killed run left a part");
        left
    }

    /// A stream that has read row 1..=11 once and finds a change of each; nothing for another class.
    fn only_changes(&mut self, class: Class) -> Vec<i64> {
        if class == Class::Cdc {
            self.finished(class);
            (1..=11).for_each(|id| self.scn.update(id));
        }
        vec![]
    }
}

/// A file no run of rivet writes.
const STRAY: &str = "stray.txt";

/// `run --resume` of every class `kind` runs, over a prefix in the state `verdict` names.
fn a_resume_over(kind: SourceType, verdict: VerdictKind) {
    needs_stream::<()>(kind);
    for class in classes(kind) {
        eprintln!("{verdict:?}: {class:?}");
        a_resume_of(kind, verdict, class);
    }
}

/// `run --resume` of one `class`: refused twice, or a delivery of exactly what [`resumed`] says.
fn a_resume_of(kind: SourceType, verdict: VerdictKind, class: Class) {
    let mut export = Export::new(kind);
    export.become_class(class);
    let first = export.leave(verdict, class);
    let want = resumed(kind, verdict, class);
    let last = match (want, class) {
        (Resumed::Again, Class::CheckpointedPaging) => 10,
        _ => 13,
    };
    let two_runs = verdict == VerdictKind::CompleteGone && class == Class::Cursor;
    export.insert(
        if class == Class::Cdc || two_runs {
            12
        } else {
            11
        }..=last,
    );
    let stream = class == Class::Cdc;
    if let Resumed::Refused(code, exit) = want {
        return export.refuses_twice(&["run", "--resume"], Refused::by_code(code, exit));
    }
    if stream {
        export.scn.settle();
    }
    let out = export.scn.rig.cli(&["run", "--resume"]);
    assert!(
        out.status.success(),
        "{class:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    if want == Resumed::Again {
        let held = ids_of(&read_all_parts(export.dest.path()), export.scn.pk());
        return assert_eq!(held, Vec::from_iter(1..=last), "{class:?}");
    }
    let got = if verdict == VerdictKind::NotInspectable {
        let copy = Stages::fresh();
        std::fs::write(copy.path().join("stdout.parquet"), &out.stdout).expect("keep stdout");
        ids_of(&read_all_parts(copy.path()), export.scn.pk())
    } else {
        export.added()
    };
    let stdout = verdict == VerdictKind::NotInspectable;
    let anchored = !matches!(verdict, VerdictKind::Absent | VerdictKind::Untracked);
    if stream && !stdout {
        assert!(!anchored || got == [12, 13], "{class:?}: {got:?}");
        export.streams_on(14);
    } else {
        let seen = |id: &i64| want == Resumed::Rest && first.contains(id);
        let due = Vec::from_iter((1..=13).filter(|id| !seen(id)));
        assert_eq!(got, due, "{class:?}");
    }
    if verdict == VerdictKind::Untracked {
        assert!(
            export.dest.path().join(STRAY).exists(),
            "the stray file stays"
        );
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_checkpointed_paging_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Snapshot, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_checkpointed_paging_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Snapshot, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_checkpointed_paging_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Snapshot, Class::CheckpointedPaging),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_checkpointed_paging_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Snapshot, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_paging_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Snapshot, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_paging_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Snapshot, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_paging_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Snapshot, Class::UncheckpointedPaging),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_paging_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Snapshot, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_cdc_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Snapshot, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_cdc_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Snapshot, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_cdc_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Snapshot, Class::Cdc),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_cdc_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Snapshot, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_snapshot_to_cdc_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_switch_of_mode_class(
        SourceType::Mongo,
        Switch::between(Class::Snapshot, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_snapshot_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::CheckpointedPaging, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_snapshot_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::CheckpointedPaging, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_snapshot_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::CheckpointedPaging, Class::Snapshot),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_snapshot_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::CheckpointedPaging, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_paging_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::CheckpointedPaging, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_paging_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::CheckpointedPaging, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_paging_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::CheckpointedPaging, Class::UncheckpointedPaging),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_paging_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::CheckpointedPaging, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_cdc_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::CheckpointedPaging, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_cdc_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::CheckpointedPaging, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_cdc_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::CheckpointedPaging, Class::Cdc),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_checkpointed_paging_to_cdc_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::CheckpointedPaging, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_snapshot_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::UncheckpointedPaging, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_snapshot_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::UncheckpointedPaging, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_snapshot_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::UncheckpointedPaging, Class::Snapshot),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_snapshot_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::UncheckpointedPaging, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_checkpointed_paging_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::UncheckpointedPaging, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_checkpointed_paging_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::UncheckpointedPaging, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_checkpointed_paging_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::UncheckpointedPaging, Class::CheckpointedPaging),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_checkpointed_paging_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::UncheckpointedPaging, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_cdc_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::UncheckpointedPaging, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_cdc_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::UncheckpointedPaging, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_cdc_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::UncheckpointedPaging, Class::Cdc),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_paging_to_cdc_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::UncheckpointedPaging, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_snapshot_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Cursor, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_snapshot_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Cursor, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_snapshot_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Cursor, Class::Snapshot),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_snapshot_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Cursor, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_snapshot_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_switch_of_mode_class(
        SourceType::Mongo,
        Switch::between(Class::Cursor, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_checkpointed_paging_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Cursor, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_checkpointed_paging_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Cursor, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_checkpointed_paging_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Cursor, Class::CheckpointedPaging),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_checkpointed_paging_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Cursor, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_paging_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Cursor, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_paging_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Cursor, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_paging_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Cursor, Class::UncheckpointedPaging),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_paging_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Cursor, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_cdc_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Cursor, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_cdc_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Cursor, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_cdc_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Cursor, Class::Cdc),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_cdc_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Cursor, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cursor_to_cdc_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_switch_of_mode_class(
        SourceType::Mongo,
        Switch::between(Class::Cursor, Class::Cdc),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_snapshot_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Cdc, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_snapshot_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Cdc, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_snapshot_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Cdc, Class::Snapshot),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_snapshot_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Cdc, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_snapshot_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_switch_of_mode_class(
        SourceType::Mongo,
        Switch::between(Class::Cdc, Class::Snapshot),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_checkpointed_paging_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Cdc, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_checkpointed_paging_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Cdc, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_checkpointed_paging_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Cdc, Class::CheckpointedPaging),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_checkpointed_paging_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Cdc, Class::CheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_paging_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Cdc, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_paging_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Cdc, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_paging_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Cdc, Class::UncheckpointedPaging),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_paging_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Cdc, Class::UncheckpointedPaging),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_cursor_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_switch_of_mode_class(
        SourceType::Postgres,
        Switch::between(Class::Cdc, Class::Cursor),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_cursor_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_switch_of_mode_class(
        SourceType::Mysql,
        Switch::between(Class::Cdc, Class::Cursor),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_cursor_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_switch_of_mode_class(
        SourceType::Mssql,
        Switch::between(Class::Cdc, Class::Cursor),
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_cursor_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_switch_of_mode_class(
        SourceType::Oracle,
        Switch::between(Class::Cdc, Class::Cursor),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn switch_cdc_to_cursor_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_switch_of_mode_class(
        SourceType::Mongo,
        Switch::between(Class::Cdc, Class::Cursor),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_absent_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over(SourceType::Postgres, VerdictKind::Absent)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_absent_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over(SourceType::Mysql, VerdictKind::Absent)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_absent_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over(SourceType::Mssql, VerdictKind::Absent)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_absent_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over(SourceType::Oracle, VerdictKind::Absent)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_absent_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_over(SourceType::Mongo, VerdictKind::Absent)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_untracked_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over(SourceType::Postgres, VerdictKind::Untracked)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_untracked_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over(SourceType::Mysql, VerdictKind::Untracked)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_untracked_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over(SourceType::Mssql, VerdictKind::Untracked)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_untracked_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over(SourceType::Oracle, VerdictKind::Untracked)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_untracked_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_over(SourceType::Mongo, VerdictKind::Untracked)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_partial_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over(SourceType::Postgres, VerdictKind::Partial)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_partial_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over(SourceType::Mysql, VerdictKind::Partial)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_partial_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over(SourceType::Mssql, VerdictKind::Partial)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_partial_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over(SourceType::Oracle, VerdictKind::Partial)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_partial_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_over(SourceType::Mongo, VerdictKind::Partial)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_complete_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over(SourceType::Postgres, VerdictKind::Complete)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_complete_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over(SourceType::Mysql, VerdictKind::Complete)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_complete_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over(SourceType::Mssql, VerdictKind::Complete)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_complete_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over(SourceType::Oracle, VerdictKind::Complete)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_complete_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_over(SourceType::Mongo, VerdictKind::Complete)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_complete_gone_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over(SourceType::Postgres, VerdictKind::CompleteGone)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_complete_gone_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over(SourceType::Mysql, VerdictKind::CompleteGone)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_complete_gone_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over(SourceType::Mssql, VerdictKind::CompleteGone)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_complete_gone_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over(SourceType::Oracle, VerdictKind::CompleteGone)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_complete_gone_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_over(SourceType::Mongo, VerdictKind::CompleteGone)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_lost_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over(SourceType::Postgres, VerdictKind::Lost)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_lost_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over(SourceType::Mysql, VerdictKind::Lost)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_lost_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over(SourceType::Mssql, VerdictKind::Lost)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_lost_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over(SourceType::Oracle, VerdictKind::Lost)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_lost_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_over(SourceType::Mongo, VerdictKind::Lost)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_foreign_mode_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over(SourceType::Postgres, VerdictKind::ForeignMode)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_foreign_mode_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over(SourceType::Mysql, VerdictKind::ForeignMode)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_foreign_mode_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over(SourceType::Mssql, VerdictKind::ForeignMode)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_foreign_mode_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over(SourceType::Oracle, VerdictKind::ForeignMode)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_foreign_mode_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_over(SourceType::Mongo, VerdictKind::ForeignMode)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_foreign_export_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over(SourceType::Postgres, VerdictKind::ForeignExport)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_foreign_export_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over(SourceType::Mysql, VerdictKind::ForeignExport)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_foreign_export_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over(SourceType::Mssql, VerdictKind::ForeignExport)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_foreign_export_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over(SourceType::Oracle, VerdictKind::ForeignExport)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_foreign_export_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_over(SourceType::Mongo, VerdictKind::ForeignExport)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_unreadable_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over(SourceType::Postgres, VerdictKind::Unreadable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_unreadable_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over(SourceType::Mysql, VerdictKind::Unreadable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_unreadable_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over(SourceType::Mssql, VerdictKind::Unreadable)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_unreadable_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over(SourceType::Oracle, VerdictKind::Unreadable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_unreadable_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_over(SourceType::Mongo, VerdictKind::Unreadable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_not_inspectable_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_resume_over(SourceType::Postgres, VerdictKind::NotInspectable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_not_inspectable_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_resume_over(SourceType::Mysql, VerdictKind::NotInspectable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_not_inspectable_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_resume_over(SourceType::Mssql, VerdictKind::NotInspectable)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_not_inspectable_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_resume_over(SourceType::Oracle, VerdictKind::NotInspectable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn resume_over_not_inspectable_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_resume_over(SourceType::Mongo, VerdictKind::NotInspectable)
}

// @generated end

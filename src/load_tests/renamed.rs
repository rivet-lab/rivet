//! Columns the source renamed: what each part is read as, and what the loaded tables take.

use crate::load::plan::{LoadMode, LoadPlan, LoadTarget};
use crate::load_tests::driver::{FakeLoader, run_manifest};
use crate::manifest::{ColumnRename, RunManifest};
use crate::types::target::{FileColumn, TargetColumnSpec};
use rivet_load::facade::load::renamed::{HeldColumn, Renames};

type Run = (String, RunManifest);

/// The run `id` that ended in minute `at` and says `renames`, as (from, to, parts before).
fn run(id: &str, at: u32, parts: &[&str], renames: &[(&str, &str, Option<usize>)]) -> Run {
    let mut run = run_manifest(id, "x.parquet");
    let one = run.parts.remove(0);
    let named = |path: &&str| crate::manifest::ManifestPart {
        path: (*path).into(),
        ..one.clone()
    };
    run.parts = parts.iter().map(named).collect();
    run.finished_at = format!("2026-12-26T10:{at:02}:00+00:00");
    run.mode = "cdc".into();
    let stated = |&(from, to, parts_before): &(&str, &str, Option<usize>)| ColumnRename {
        from: from.into(),
        to: to.into(),
        parts_before,
    };
    run.renamed_columns = (!renames.is_empty()).then(|| renames.iter().map(stated).collect());
    (format!("p/manifest-{id}.json"), run)
}

/// A plan of a change stream whose table has `columns` now.
fn plan(columns: &[&str]) -> LoadPlan {
    let mut plan = crate::load_tests::test_plan(LoadMode::Cdc, "gs://b/p/");
    let spec = crate::load_tests::driver::spec_ok().remove(0);
    let named = |c: &&str| TargetColumnSpec {
        column_name: (*c).into(),
        ..spec.clone()
    };
    plan.specs = columns.iter().map(named).collect();
    plan
}

/// Per group of `parts`, its files and where they hold each column of `plan`.
fn read_as(plan: &LoadPlan, runs: &[Run], parts: &[&str]) -> Vec<(Vec<String>, Vec<String>)> {
    let uris: Vec<String> = parts.iter().map(|p| format!("gs://b/p/{p}")).collect();
    let groups = Renames::of(plan, runs).unwrap();
    let groups = groups.groups(&plan.specs, &uris).unwrap();
    let held = |s: &TargetColumnSpec| match &s.read_from {
        None => s.column_name.clone(),
        Some(FileColumn::Named(held)) => format!("{}<{held}", s.column_name),
        Some(FileColumn::Absent) => format!("{}-", s.column_name),
    };
    groups
        .iter()
        .map(|g| (g.uris.clone(), g.specs.iter().map(held).collect()))
        .collect()
}

fn owned(names: &[&str]) -> Vec<String> {
    names.iter().map(ToString::to_string).collect()
}

/// The runs are told apart by when they ended, not by their place in the listing, and a part before a rename inside its own run by its place in it.
#[test]
fn each_part_is_read_under_the_names_it_was_written_with() {
    let runs = [
        run("c", 3, &["c1", "c2"], &[("x", "y", Some(1))]),
        run("a", 1, &["a1"], &[]),
        run("b", 2, &["b1"], &[("w", "x", None)]),
    ];
    let read = read_as(&plan(&["id", "y"]), &runs, &["a1", "b1", "c1", "c2"]);
    let want = [
        (owned(&["gs://b/p/a1"]), owned(&["id", "y<w"])),
        (
            owned(&["gs://b/p/b1", "gs://b/p/c1"]),
            owned(&["id", "y<x"]),
        ),
        (owned(&["gs://b/p/c2"]), owned(&["id", "y"])),
    ];
    assert_eq!(read, want);
}

/// A new column under a name another one gave up is no column of a part written before.
#[test]
fn a_name_given_up_and_taken_again_is_two_columns() {
    let runs = [
        run("a", 1, &["a1"], &[]),
        run("b", 2, &["b1"], &[("w", "x", None)]),
    ];
    let read = read_as(&plan(&["x", "w"]), &runs, &["a1", "b1"]);
    assert_eq!(read[0].1, owned(&["x<w", "w-"]));
    assert_eq!(read[1].1, owned(&["x", "w"]));
}

/// A part written before a rename is checked under the name it holds the list by, for its form and for a NULL element.
#[test]
fn a_list_is_checked_under_the_name_its_part_holds() {
    use crate::types::target::BqType;
    use arrow::array::{Int32Builder, ListBuilder};
    let dir = tempfile::tempdir().unwrap();
    let store = crate::destination::gcs::GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
    let write = |path: &str, column: &str, element: &str, items: &[Option<i32>]| {
        let field = arrow::datatypes::Field::new(element, arrow::datatypes::DataType::Int32, true);
        let mut lists = ListBuilder::new(Int32Builder::new()).with_field(field);
        lists.append_value(items.iter().copied());
        let lists = crate::test_arrow::array_ref(lists.finish());
        let batch = arrow::record_batch::RecordBatch::try_from_iter([(column, lists)]).unwrap();
        let mut bytes = Vec::new();
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        std::fs::create_dir_all(dir.path().join("p")).unwrap();
        std::fs::write(dir.path().join("p").join(path), bytes).unwrap();
    };
    let mut now = plan(&["x"]);
    now.specs[0].target_type = BqType::PlainArray(Box::new(BqType::Int64)).into();
    let runs = [
        run("a", 1, &["a1"], &[]),
        run("b", 2, &["b1"], &[("w", "x", None)]),
    ];
    let renames = Renames::of(&now, &runs).unwrap();
    let uris = owned(&["gs://b/p/a1", "gs://b/p/b1"]);
    let check = |element: &str, items: &[Option<i32>]| {
        write("a1", "w", element, items);
        write("b1", "x", "element", &[Some(1)]);
        rivet_load::facade::load::target_range::refuse_unholdable_parts(
            &store, &now, &renames, &uris,
        )
        .map_err(|e| format!("{e:#}"))
    };
    check("element", &[Some(1)]).unwrap();
    let hole = check("element", &[Some(1), None]).unwrap_err();
    assert!(
        hole.contains("a1: column `w` holds a NULL element"),
        "{hole}"
    );
    let nested = check("item", &[Some(1)]).unwrap_err();
    assert!(
        nested.contains("a1: the list `w` was exported before"),
        "{nested}"
    );
}

/// A name back where it was is read as it is, and no run without a rename groups anything.
#[test]
fn a_rename_taken_back_and_no_rename_read_every_part_as_it_is() {
    let back = [
        run("a", 1, &["a1"], &[]),
        run("b", 2, &["b1"], &[("w", "x", None)]),
        run("c", 3, &["c1"], &[("x", "w", None)]),
    ];
    let read = read_as(&plan(&["w"]), &back, &["a1", "b1", "c1"]);
    let names: Vec<_> = read.iter().map(|(_, names)| names[0].as_str()).collect();
    assert_eq!(names, ["w", "w<x", "w"]);
    let none = read_as(&plan(&["w"]), &back[..1], &["a1"]);
    assert_eq!(none, [(owned(&["gs://b/p/a1"]), owned(&["w"]))]);
}

/// A change stream and an incremental load carry a rename: a full load makes its table anew under the names of now, and runs without one need no order.
#[test]
fn a_full_load_carries_no_rename() {
    let runs = [run("a", 1, &["a1"], &[("w", "x", None)])];
    let mut full = plan(&["x"]);
    for mode in [LoadMode::Cdc, LoadMode::Incremental] {
        full.mode = mode;
        assert!(!Renames::of(&full, &runs).unwrap().is_empty());
    }
    full.mode = LoadMode::Full;
    assert!(Renames::of(&full, &runs).unwrap().is_empty());
    let mut undated = [run("a", 1, &["a1"], &[])];
    undated[0].1.finished_at = "then".into();
    let none = Renames::of(&plan(&["x"]), &undated);
    assert!(none.unwrap().is_empty(), "no rename, no order to ask for");
}

/// Whether an incremental load into `target` carries the rename of a run that started in minute 2, when a whole pass started in minute `pass`.
fn carries_over(target: &LoadTarget, pass: u32) -> bool {
    let started = |(key, mut m): Run, at: u32| {
        m.started_at = format!("2026-12-26T10:{at:02}:00+00:00");
        (key, m)
    };
    let mut whole = run("p", pass, &["p1"], &[]);
    let reads = crate::manifest::ExtractionMetadata {
        strategy: "keyset".into(),
        cursor_column: None,
        cursor_type: None,
        cursor_low: Some("1".into()),
        cursor_high: None,
        source_row_count: None,
        from_first_key: Some(true),
    };
    whole.1.source.extraction = Some(reads.clone());
    let mut renaming = run("b", 2, &["b1"], &[("w", "x", None)]);
    renaming.1.source.extraction = Some(crate::manifest::ExtractionMetadata {
        from_first_key: None,
        ..reads
    });
    let mut plan = plan(&["x"]);
    plan.mode = LoadMode::Incremental;
    plan.load.target = target.clone();
    !Renames::of(&plan, &[started(whole, pass), started(renaming, 2)])
        .unwrap()
        .is_empty()
}

/// A whole pass after a rename makes it past for a warehouse that renames no column, and only for it.
#[test]
fn a_later_whole_pass_outdates_a_rename_the_warehouse_cannot_take() {
    let iceberg = LoadTarget::Iceberg;
    let bigquery = plan(&[]).load.target;
    assert!(carries_over(&iceberg, 1));
    assert!(!carries_over(&iceberg, 2) && !carries_over(&iceberg, 3));
    assert!(carries_over(&bigquery, 3));
}

/// A rename the tables cannot take names the way out of the load's own mode.
#[test]
fn a_refused_rename_names_the_way_out_of_its_mode() {
    let mut now = plan(&["id", "x"]);
    for (mode, says) in [
        (LoadMode::Cdc, "baseline"),
        (LoadMode::Incremental, "rivet state reset"),
    ] {
        now.mode = mode;
        let said = refused_by_a_warehouse_that_renames_nothing(&now, &["w"], "x", false);
        let said = said.unwrap();
        assert!(said.contains(says), "{said}");
        assert_eq!(
            said.contains("under its names of now"),
            mode != LoadMode::Cdc
        );
    }
}

/// A told value follows its column to the name it has now.
#[test]
fn a_run_names_a_column_as_it_was_when_the_run_ended() {
    let runs = [
        run("a", 1, &[], &[]),
        run("b", 2, &[], &[("w", "x", None)]),
        run("c", 3, &[], &[("x", "y", None)]),
    ];
    let renames = Renames::of(&plan(&["y"]), &runs).unwrap();
    let now = |id: &str, column: &str| renames.name_now(&format!("p/manifest-{id}.json"), column);
    assert_eq!(
        (now("a", "w"), now("b", "x"), now("c", "y"), now("c", "x")),
        ("y".into(), "y".into(), "y".into(), "x".into())
    );
}

/// One rename of a table: the table, the name before and the name after.
type Step = (String, String, String);

/// What the tables `held` owe for a rename of `w` to `x`, or the code and the words of the refusal.
fn owed(plan: &LoadPlan, held: &[(&str, &[(&str, bool)])]) -> Result<Vec<Step>, (String, String)> {
    let loader = held
        .iter()
        .fold(FakeLoader::default(), |loader, (t, cols)| {
            let column = |&(name, lays_out): &(&str, bool)| HeldColumn {
                name: name.into(),
                lays_out,
            };
            loader.with_columns(t, cols.iter().map(column).collect())
        });
    let runs = [run("a", 1, &[], &[("w", "x", None)])];
    let renames = Renames::of(plan, &runs).unwrap();
    renames.owed(plan, &loader).map_err(|e| {
        let code = crate::error::error_code(&e).unwrap_or_default().to_string();
        (code, format!("{e:#}"))
    })
}

fn step(table: &str) -> (String, String, String) {
    (table.into(), "w".into(), "x".into())
}

/// Every table that still has the old name owes the rename; one that has the new name, or neither, owes nothing.
#[test]
fn a_table_owes_the_rename_until_it_has_it() {
    let now = plan(&["id", "x"]);
    let t = now.table.clone();
    let log = format!("{t}__changes");
    let old: &[(&str, bool)] = &[("id", true), ("w", false)];
    let new: &[(&str, bool)] = &[("id", true), ("x", false)];
    assert_eq!(
        owed(&now, &[(&log, old), (&t, old)]),
        Ok(vec![step(&log), step(&t)])
    );
    assert_eq!(owed(&now, &[(&log, new), (&t, old)]), Ok(vec![step(&t)]));
    assert_eq!(owed(&now, &[(&log, &[("id", true)])]), Ok(vec![]));
}

/// A table that cannot take the name stops the load by code: laid out by the column, or with another column of that name.
#[test]
fn a_rename_the_table_cannot_take_is_refused() {
    const CONFLICT: &str = "RIVET_LOAD_TARGET_OBJECT_CONFLICT";
    let now = plan(&["id", "x"]);
    let log = format!("{}__changes", now.table);
    for (held, says) in [
        (
            &[("id", false), ("w", true)][..],
            "is sorted, clustered or partitioned by `w`",
        ),
        (&[("x", false), ("w", false)], "already holds a column `x`"),
        (&[("w", false), ("x", false)], "already holds a column `x`"),
    ] {
        let (code, said) = owed(&now, &[(&log, held)]).unwrap_err();
        assert_eq!(code, CONFLICT);
        assert!(
            said.contains(says) && said.contains("Nothing was written"),
            "{said}"
        );
    }
    let unsafe_name = plan(&["id", "x"]);
    let runs = [run("a", 1, &[], &[("w", "x y", None)])];
    let renames = Renames::of(&unsafe_name, &runs).unwrap();
    let held = HeldColumn {
        name: "w".into(),
        lays_out: false,
    };
    let loader = FakeLoader::default().with_columns(&log, vec![held]);
    let err = renames.owed(&unsafe_name, &loader).unwrap_err();
    crate::error::assert_coded(&err, "RIVET_LOAD_IDENTIFIER_UNSAFE", 1);
}

/// What a warehouse that renames nothing says of a rename of `w` to `to`, its table holding `held`, and an older part waiting or not.
fn refused_by_a_warehouse_that_renames_nothing(
    plan: &LoadPlan,
    held: &[&str],
    to: &str,
    waits: bool,
) -> Option<String> {
    let column = |name: &&str| HeldColumn {
        name: (*name).into(),
        lays_out: false,
    };
    let loader = FakeLoader::default()
        .with_columns(&plan.table, held.iter().map(column).collect())
        .that_renames_nothing()
        .that_folds_column_names();
    let parts: &[&str] = if waits { &["a1"] } else { &[] };
    let runs = [
        run("a", 1, parts, &[]),
        run("b", 2, &["b1"], &[("w", to, None)]),
    ];
    let owed = Renames::of(plan, &runs).unwrap().owed(plan, &loader);
    let refused = owed.map(|owed| assert_eq!(owed, [])).err()?;
    crate::error::assert_coded(&refused, "RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5);
    Some(format!("{refused:#}"))
}

/// A warehouse that renames nothing stops while its table or a waiting part holds the older name, and not at a name it takes for the same one or a table that has the new name already.
#[test]
fn a_warehouse_that_renames_nothing_stops_only_while_the_older_name_is_held() {
    let now = plan(&["id", "x"]);
    let stops = |held: &[&str], to: &str, waits: bool| {
        refused_by_a_warehouse_that_renames_nothing(&now, held, to, waits)
    };
    for (held, waits) in [(&["id", "w"][..], false), (&["id"], true), (&["x"], true)] {
        let said = stops(held, "x", waits).unwrap();
        assert!(said.contains("`w` to `x`"), "{said}");
    }
    assert_eq!(stops(&["id", "x"], "x", false), None);
    assert_eq!(stops(&["id", "w"], "W", true), None);
}

/// Where the source has a new column under the old name, a table with the old name after the new one took the rename in an earlier load.
#[test]
fn a_table_with_both_names_took_the_rename_when_the_old_one_was_added_after() {
    let both = plan(&["id", "x", "w"]);
    let log = format!("{}__changes", both.table);
    let taken = owed(
        &both,
        &[(&log, &[("id", false), ("x", false), ("w", false)])],
    );
    assert_eq!(taken, Ok(vec![]));
    assert!(owed(&both, &[(&log, &[("w", false), ("x", false)])]).is_err());
}

/// BigQuery's look-alike letters are made Latin in the table's names and looked up by the file's own.
#[test]
fn a_renamed_column_spelled_with_lookalikes_is_read_and_renamed_by_its_two_names() {
    let mut now = plan(&["comment"]);
    now.load.target = LoadTarget::Bigquery {
        project: "p".into(),
        dataset: "d".into(),
    };
    now.renames = vec![("\u{441}omment".to_string(), "comment".to_string())];
    let runs = [
        run("a", 1, &["a1"], &[]),
        run("b", 2, &[], &[("n\u{43e}te", "\u{441}omment", None)]),
    ];
    let read = read_as(&now, &runs, &["a1"]);
    assert_eq!(read[0].1, owned(&["comment<n\u{43e}te"]));
    let held = HeldColumn {
        name: "note".into(),
        lays_out: false,
    };
    let loader = FakeLoader::default().with_columns(&now.table, vec![held]);
    let renames = Renames::of(&now, &runs).unwrap();
    let owes = renames.owed(&now, &loader).unwrap();
    assert_eq!(owes, [(now.table.clone(), "note".into(), "comment".into())]);
}

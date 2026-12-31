//! Cleanups of a table in a local directory: what goes, what stays, and what an interrupted one leaves to the next.

use std::cell::RefCell;
use std::collections::{BTreeSet, HashSet};

use anyhow::Result;

use crate::iceberg::expire::{staying, sweep};
use crate::iceberg::rewrite::tests::Dir;
use crate::load::merge::{Exported, MergeControl as _, Swept};

/// The names of the files under the table, by its directory.
fn files(d: &Dir) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut dirs = vec![d.dir.path().to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let name = path.strip_prefix(d.dir.path()).unwrap();
                out.insert(name.display().to_string());
            }
        }
    }
    out
}

/// The store key of the file `name`.
fn key(d: &Dir, name: &str) -> String {
    d.place().key(name).unwrap()
}

/// The time of the table's newest version, with the clock moved past it.
fn mark(d: &Dir) -> i64 {
    let at = d.held().metadata.history.last_updated_ms;
    std::thread::sleep(std::time::Duration::from_millis(3));
    at
}

/// Clean up what was replaced before `before`, with `loaded` and `pending` as the exported files.
fn swept(d: &Dir, before: i64, loaded: &[&str], pending: &[&str]) -> Swept {
    let exported = Exported {
        loaded: loaded.iter().map(|n| key(d, n)).collect(),
        pending: pending.iter().map(|n| key(d, n)).collect(),
    };
    d.loader.sweep(before, &exported, &|_| Ok(())).unwrap()
}

/// A table of two loads and a compaction: `a` lost a row and was written again, `b` stands; with the time of each version.
fn compacted() -> (Dir, [i64; 3]) {
    let d = Dir::new();
    d.load(Some(&[d.rows("a.parquet", &[1, 2], "a")]), &[], 2);
    let first = mark(&d);
    d.load(None, &[d.rows("b.parquet", &[2, 3], "b")], 2);
    let second = mark(&d);
    d.loader.rewrite().unwrap();
    let third = mark(&d);
    (d, [first, second, third])
}

/// The metadata files a table of `d` needs to be read as it stands, and nothing more.
fn whole(d: &Dir) -> usize {
    let held = d.held();
    let snapshots: Vec<_> = held.metadata.history.snapshots.iter().collect();
    let needs = d.place().needs(&snapshots, false).unwrap();
    needs.manifests.len() + needs.lists.len()
}

/// A version stays while it is or was current after the limit; the one that was current at the limit stays too.
#[test]
fn versions_that_were_current_after_the_limit_stay() {
    let (d, [first, second, third]) = compacted();
    let before = files(&d);
    assert_eq!(swept(&d, first - 1, &["a.parquet"], &[]), Swept::default());
    assert_eq!(swept(&d, first, &["a.parquet"], &[]), Swept::default());
    assert_eq!(files(&d), before, "nothing is old");

    let rows = d.seen();
    let done = swept(&d, second, &["a.parquet", "b.parquet"], &[]);
    assert_eq!((done.versions, done.files), (1, 0));
    assert!(files(&d).contains("a.parquet"), "version 2 still reads it");

    let done = swept(&d, third, &["a.parquet", "b.parquet"], &[]);
    assert_eq!(
        (done.versions, done.files),
        (1, 2),
        "the file and its vector"
    );
    assert_eq!(d.seen(), rows);
    let left = files(&d);
    assert!(!left.contains("a.parquet") && left.contains("b.parquet"));
    let history = d.held().metadata.history;
    assert_eq!(
        (history.snapshots.len(), history.snapshot_log.len()),
        (1, 1)
    );
}

/// After a cleanup of all that is old, the directory holds only what the table needs, and a second one finds nothing.
#[test]
fn a_cleaned_table_holds_no_file_it_does_not_need() {
    let (d, [.., third]) = compacted();
    swept(&d, third, &["a.parquet", "b.parquet"], &[]);
    let limit = mark(&d);
    assert_eq!(swept(&d, limit, &[], &[]), Swept::default());
    let left = files(&d);
    let data = left.iter().filter(|f| f.ends_with(".parquet")).count();
    let versions = left.iter().filter(|f| f.ends_with(".metadata.json"));
    assert_eq!((data, versions.count()), (2, 1), "{left:?}");
    assert_eq!(left.len(), 2 + 1 + 1 + whole(&d), "{left:?}");
    d.load(None, &[d.rows("c.parquet", &[1, 4], "c")], 2);
    assert_eq!(d.seen().len(), 4, "the table takes the next load");
}

/// A run that no load has taken in keeps its files, also one an old version held.
#[test]
fn a_file_that_waits_for_a_load_is_not_deleted() {
    let (d, [.., third]) = compacted();
    d.rows("next.parquet", &[9], "n");
    let done = swept(
        &d,
        third,
        &["a.parquet", "b.parquet"],
        &["next.parquet", "a.parquet"],
    );
    assert_eq!((done.versions, done.files), (1 + 1, 1), "the vector only");
    let left = files(&d);
    assert!(left.contains("next.parquet") && left.contains("a.parquet"));
}

/// A tag another writer set keeps its version with all that is under it.
#[test]
fn a_tagged_version_and_its_files_stay() {
    let (d, [.., third]) = compacted();
    let mut held = d.held();
    let old = held.metadata.history.snapshots[1].snapshot_id;
    let tag = serde_json::json!({ "snapshot-id": old, "type": "tag" });
    held.metadata.history.refs.insert("kept".to_string(), tag);
    let exported = Exported {
        loaded: vec![key(&d, "a.parquet")],
        pending: HashSet::new(),
    };
    let done = sweep(d.place(), &held, third, &exported, &|_| Ok(())).unwrap();
    assert_eq!(done, Swept::default());
    assert!(files(&d).contains("a.parquet"));
}

/// The files of a compaction that died before its commit go once they are old; a younger one's stay.
#[test]
fn the_files_of_a_dead_compaction_go_when_they_are_old() {
    let (d, [.., third]) = compacted();
    let old = format!("data/compact-{third}-x-0.parquet");
    let half = format!("{old}.x.tmp");
    let new = format!("data/compact-{}-x-0.parquet", third + 1);
    for name in [&old, &half, &new, &"data/compact-x.parquet".to_string()] {
        d.rows(name, &[1], "x");
    }
    swept(&d, third, &[], &[]);
    let left = files(&d);
    assert!(!left.contains(&old) && !left.contains(&half));
    assert!(left.contains(&new) && left.contains("data/compact-x.parquet"));
    assert_eq!(d.seen().len(), 3);
}

/// The runs' manifests are retired before the first file goes, and a failure there deletes nothing.
#[test]
fn nothing_is_deleted_when_the_manifests_cannot_be_retired() {
    let (d, [.., third]) = compacted();
    let before = files(&d);
    let exported = Exported {
        loaded: vec![key(&d, "a.parquet")],
        pending: HashSet::new(),
    };
    let told = RefCell::new(BTreeSet::new());
    let refuses = |files: &BTreeSet<String>| -> Result<()> {
        told.borrow_mut().extend(files.iter().cloned());
        rivet_bail!(crate::error::codes::DEST_REQUEST_FAILED, "no answer")
    };
    assert!(d.loader.sweep(third, &exported, &refuses).is_err());
    assert_eq!(files(&d), before);
    assert!(told.borrow().contains(&key(&d, "a.parquet")));
}

/// A cleanup that stopped after any number of its deletions leaves a table that reads and loads, and the next one ends the work.
#[test]
fn an_interrupted_cleanup_is_ended_by_the_next() {
    for stop in 0..4 {
        let (d, [.., third]) = compacted();
        let held = d.held();
        let old: Vec<_> = held.metadata.history.snapshots.iter().take(2).collect();
        let stays: Vec<_> = held.metadata.history.snapshots.iter().skip(2).collect();
        let (left, needed) = (
            d.place().needs(&old, true).unwrap(),
            d.place().needs(&stays, false).unwrap(),
        );
        let waves = [
            left.files.difference(&needed.files),
            left.manifests.difference(&needed.manifests),
            left.lists.difference(&needed.lists),
        ];
        for wave in waves.into_iter().take(stop) {
            d.place().remove(wave).unwrap();
        }
        let rows = d.seen();
        d.load(None, &[d.rows("c.parquet", &[7], "c")], 1);
        assert_eq!(d.seen().len(), rows.len() + 1, "stopped after {stop}");
        swept(&d, third, &["a.parquet"], &[]);
        let left = files(&d);
        assert!(!left.contains("a.parquet"), "stopped after {stop}");
        let versions = d.held().metadata.history.snapshots.len();
        assert_eq!(versions, 2, "stopped after {stop}");
    }
}

/// A version that stays and has lost a metadata file refuses the cleanup with nothing deleted.
#[test]
fn a_missing_file_of_a_kept_version_stops_the_cleanup() {
    let (d, [_, second, _]) = compacted();
    let held = d.held();
    let kept = &held.metadata.history.snapshots[1];
    let list = kept.manifest_list.strip_prefix("file://").unwrap();
    std::fs::remove_file(list).unwrap();
    let before = files(&d);
    let exported = Exported {
        loaded: vec![key(&d, "a.parquet")],
        pending: HashSet::new(),
    };
    let done = d.loader.sweep(second, &exported, &|_| Ok(()));
    let said = format!("{:#}", done.unwrap_err());
    assert!(
        said.contains("names 2 metadata file(s) and 1 of them exist"),
        "{said}"
    );
    assert_eq!(files(&d), before);
}

/// A version no branch leads to stays only while it is younger than the limit.
#[test]
fn a_version_no_branch_leads_to_stays_by_its_age() {
    let (d, [_, second, _]) = compacted();
    let mut history = d.held().metadata.history;
    let ids: Vec<i64> = history.snapshots.iter().map(|s| s.snapshot_id).collect();
    history.current_snapshot_id = Some(ids[0]);
    let limit = history.snapshots[1].timestamp_ms;
    assert_eq!(limit, second);
    assert_eq!(staying(&history, limit), HashSet::from([ids[0], ids[2]]));
}

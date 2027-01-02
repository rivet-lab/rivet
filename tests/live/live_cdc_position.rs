//! Where a CDC stream goes on from: the position its state keeps, over an upgrade and back, a stop while it is moved, an edited config, a state that is lost and a state that takes no position.

use crate::common::need::*;
use crate::common::position;
use crate::common::*;
use crate::live_cdc_axis::delivered;
use crate::live_sabotage::not_sqlite_state;
use rivet::config::SourceType;
use std::path::{Path, PathBuf};

/// A stream of `kind` on the state `url` names, its `checkpoint:` line a file beside the config.
fn naming_a_file(kind: SourceType, label: &str, url: Option<String>) -> CdcScenario {
    CdcScenario::seeded(kind, label, 0, &|rig, _| {
        let rig = rig.relative_checkpoint("cdc.ckpt");
        match &url {
            Some(url) => rig.on_state(url.clone()),
            None => rig,
        }
    })
}

/// The states every body here runs on: SQLite beside the config, and a PostgreSQL database of its own.
fn each_state(mut body: impl FnMut(Option<String>)) {
    body(None);
    let scratch = ScratchStateDb::new("cdcpos");
    body(Some(scratch.url()));
}

/// Write row `id` and run the stream.
fn deliver(scn: &mut CdcScenario, id: i64) {
    scn.insert(id);
    scn.settle();
    scn.rig.run_ok();
}

/// `file` with `end` after its name.
fn beside(file: &Path, end: &str) -> PathBuf {
    PathBuf::from(format!("{}{end}", file.display()))
}

/// Release 0.35's checkpoint file is moved into the state by the first run, which misses nothing and repeats nothing; with the copy of the state put back 0.35 goes on from the file named back, and on PostgreSQL from its slot once its older position is reset.
fn a_position_survives_the_upgrade_and_the_way_back(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let on_sqlite = url.is_none() && state_url_under_test().is_none();
        let mut scn = naming_a_file(kind, "pos_upgrade", url);
        let Some(old) = scn.rig.as_previous_release() else {
            return;
        };
        let config = scn.rig.config_path();
        let (out, file) = (scn.rig.out_dir(), scn.rig.checkpoint());
        old.run_ok();
        scn.insert(1);
        scn.settle();
        old.run_ok();
        let before = std::fs::read_to_string(&file).expect("0.35 keeps a file");
        for id in [2, 3] {
            deliver(&mut scn, id);
            assert!(!file.exists() && !beside(&file, ".owner").exists());
        }
        assert_eq!(delivered(kind, &out), [1, 2, 3]);
        let moved = beside(&file, ".moved-to-state");
        assert_eq!(std::fs::read_to_string(&moved).unwrap(), before);
        if !on_sqlite {
            return;
        }
        let state = config.with_file_name(".rivet_state.db");
        let copies = files_with_extension(config.parent().unwrap(), "bak");
        let [copy] = copies.as_slice() else {
            panic!("one copy of the state before the upgrade: {copies:?}")
        };
        std::fs::copy(copy, &state).expect("put the state back");
        for side in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(beside(&state, side));
        }
        scn.insert(4);
        scn.settle();
        if kind == SourceType::Postgres {
            let reset = old.cli(&["state", "reset", "--export", old.export_name()]);
            assert!(reset.status.success(), "{reset:?}");
        } else {
            std::fs::rename(&moved, &file).expect("name the file back");
        }
        let old = old.twin().no_oracle(
            "what the newer release delivered is delivered again, which the ids below show",
        );
        old.run_ok();
        let again: &[i64] = if kind == SourceType::Postgres {
            &[1, 2, 3, 4]
        } else {
            &[1, 2, 2, 3, 3, 4]
        };
        let mut ids = delivered(kind, &out);
        ids.sort_unstable();
        assert_eq!(ids, again, "0.35 goes on from its own position");
    });
}

/// A run stopped after it wrote the position into the state and before it renamed the file leaves the two alike, and the next run moves the file; a file with another position is another host's or a leftover, and the run stops until it is gone.
fn a_stop_while_the_position_is_moved_costs_nothing(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let mut scn = naming_a_file(kind, "pos_halfway", url);
        scn.rig.run_ok();
        deliver(&mut scn, 1);
        let file = scn.rig.checkpoint();
        let kept = position::kept(&file).expect("a kept position");
        std::fs::write(&file, &kept).expect("the file the stopped run left");
        deliver(&mut scn, 2);
        assert!(!file.exists() && beside(&file, ".moved-to-state").exists());
        std::fs::write(&file, &kept).expect("the file of another host");
        let ran = scn.rig.cli(&["run"]);
        assert_eq!(ran.status.code(), Some(5), "{ran:?}");
        let said = String::from_utf8_lossy(&ran.stderr);
        assert!(
            said.contains("RIVET_SOURCE_CDC_CHECKPOINT_INVALID"),
            "{said}"
        );
        assert!(said.contains(&file.display().to_string()), "{said}");
        std::fs::remove_file(&file).expect("the leftover goes");
        deliver(&mut scn, 3);
        assert_eq!(delivered(kind, &scn.rig.out_dir()), [1, 2, 3]);
    });
}

/// A stream whose export name, destination or server address is edited in its config, and edited back, goes on from the one position its `checkpoint:` line names: each change is delivered once, into the place of its run.
fn an_edited_stream_goes_on_from_its_position(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let mut scn = naming_a_file(kind, "pos_edited", url);
        scn.rig.rebuilt(|rig| {
            rig.no_oracle(
                "the oracle names a stream by what this cell edits; the ids are read below",
            )
        });
        scn.rig.run_ok();
        deliver(&mut scn, 1);
        let (first, named) = (scn.rig.out_dir(), scn.rig.export_name().to_string());
        let second = first.with_file_name("second");
        let address = scn.rig.cdc_source_url().to_string();
        let respelled = address.replace("127.0.0.1", "localhost");
        let edits: [(&str, &dyn Fn(Rig) -> Rig); 6] = [
            ("another name", &|rig| rig.export_named("renamed")),
            ("another place", &|rig| rig.dest_path(second.clone())),
            ("another address", &|rig| rig.source_url(&respelled)),
            ("the first place", &|rig| rig.dest_path(first.clone())),
            ("the first address", &|rig| rig.source_url(&address)),
            ("the first name", &|rig| rig.export_named(&named)),
        ];
        for (id, (what, edit)) in (2..).step_by(2).zip(edits) {
            scn.insert(id);
            scn.rig.rebuilt(edit);
            deliver(&mut scn, id + 1);
            let ids = [delivered(kind, &first), delivered(kind, &second)].concat();
            let mut ids: Vec<i64> = ids;
            ids.sort_unstable();
            assert_eq!(ids, (1..=id + 1).collect::<Vec<_>>(), "{kind:?}: {what}");
        }
        assert_eq!(delivered(kind, &second), [4, 5, 6, 7], "{kind:?}");
    });
}

/// A place new in each run goes on from the one before it, of its own value of the variable the checkpoint takes: each value gets each change once, and neither another value nor its `rivet state reset` moves it.
fn a_variable_of_the_checkpoint_keeps_its_values_apart(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let mut scn = naming_a_file(kind, "pos_apart", url);
        let values = ["rivet_apart_a", "rivet_apart_b"].map(unique_name);
        let _slots = (kind == SourceType::Postgres).then(|| values.each_ref().map(Slot::new));
        let out = scn.rig.out_dir();
        scn.rig.rebuilt(|mut rig| {
            let lines = rig.take_cdc_lines();
            let rig = rig.dest_path(out.join("${T}").join("${RUN}"));
            lines.iter().fold(rig, |rig, line| {
                let (key, _) = line.split_once(':').unwrap_or((line, ""));
                match key {
                    "checkpoint" | "__CKPT__" => rig.cdc_line("checkpoint: './ck_${D}'"),
                    "slot" => rig.cdc_line("slot: \"${D}\""),
                    _ => rig.cdc_line(line),
                }
            })
        });
        let on = |scn: &CdcScenario, value: &str, run: i64, args: &[&str]| {
            let run = format!("r{run}");
            let values = [("D", value), ("T", value), ("RUN", run.as_str())];
            let ran = scn.rig.cli_env(args, &values);
            assert!(ran.status.success(), "{kind:?}, {value}, {run}: {ran:?}");
            String::from_utf8_lossy(&ran.stderr).into_owned()
        };
        let run = |scn: &CdcScenario, value: &str, n: i64| {
            on(scn, value, n, &["run"]);
        };
        let [a, b] = values.each_ref().map(String::as_str);
        run(&scn, a, 0);
        run(&scn, b, 0);
        for id in 1..5 {
            scn.insert(id);
            scn.settle();
            for value in [a, b]
                .into_iter()
                .filter(|value| *value == a || id % 2 == 0)
            {
                run(&scn, value, id);
            }
        }
        scn.insert(5);
        scn.settle();
        let reset = ["state", "reset", "--export", scn.rig.export_name()];
        let said = on(&scn, a, 5, &reset);
        let other = format!("./ck_{b}");
        assert!(said.contains(&other), "{kind:?}: {said}");
        run(&scn, b, 5);
        for (value, every) in [(a, 1..=4), (b, 1..=5)] {
            let runs = (0..6).map(|n| out.join(value).join(format!("r{n}")));
            let ids: Vec<_> = runs
                .filter(|d| d.is_dir())
                .flat_map(|d| delivered(kind, &d))
                .collect();
            assert_eq!(ids, every.collect::<Vec<i64>>(), "{kind:?}, {value}");
        }
    });
}

/// A destination takes a variable whose values come back, as the days of a week do, and the checkpoint does not: every value goes on from the last one, as the one file of an older release had it.
fn a_value_that_comes_back_goes_on_from_the_last(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let mut scn = naming_a_file(kind, "pos_week", url);
        let out = scn.rig.out_dir();
        scn.rig.rebuilt(|rig| rig.dest_path(out.join("${V}")));
        let run = |scn: &CdcScenario, day: &str| {
            let ran = scn.rig.run_with_env("V", day);
            assert!(ran.status.success(), "{kind:?}, {day}: {ran:?}");
        };
        run(&scn, "mo");
        for (id, day) in (1..).zip(["tu", "mo", "tu", "mo"]) {
            scn.insert(id);
            scn.settle();
            run(&scn, day);
        }
        for (day, ids) in [("mo", [2, 4]), ("tu", [1, 3])] {
            assert_eq!(delivered(kind, &out.join(day)), ids, "{kind:?}, {day}");
        }
    });
}

/// Any host goes on from the position in a state the hosts share, whatever its disk holds; a config elsewhere that delivers to another place under the same name is refused until it has a name of its own, and then each of the two gets every change.
fn any_host_goes_on_from_the_position_in_the_state(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    let scratch = ScratchStateDb::new("cdchosts");
    let mut scn = naming_a_file(kind, "pos_hosts", Some(scratch.url()));
    let out = scn.rig.out_dir();
    let disk = tempfile::tempdir().expect("the disk of another host");
    scn.rig.run_ok();
    deliver(&mut scn, 1);
    let here = scn.rig.twin();
    scn.rig
        .rebuilt(|rig| rig.config_dir(disk.path().to_path_buf()));
    deliver(&mut scn, 2);
    assert_eq!(
        files_with_extension(disk.path(), "ckpt"),
        [""; 0].map(PathBuf::from)
    );
    scn.insert(3);
    scn.settle();
    here.run_ok();
    assert_eq!(delivered(kind, &out), [1, 2, 3], "{kind:?}");
    let second = out.with_file_name("second");
    scn.rig.rebuilt(|rig| rig.dest_path(second.clone()));
    for _ in 0..2 {
        let want = Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5);
        assert_refused(&scn.rig.run(), want);
    }
    let slot = unique_name("rivet_own_slot");
    let _slot = (kind == SourceType::Postgres).then(|| Slot::new(slot.clone()));
    scn.rig.rebuilt(|rig| rig.export_named("own"));
    if kind == SourceType::Postgres {
        scn.rig.replace_cdc_line("slot:", &format!("slot: {slot}"));
    }
    scn.rig.run_ok();
    deliver(&mut scn, 4);
    here.run_ok();
    assert_eq!(delivered(kind, &out), [1, 2, 3, 4], "{kind:?}");
    assert!(delivered(kind, &second).ends_with(&[4]), "{kind:?}");
}

/// A state that takes no position fails the run that has parts to account for, and the run after it delivers them.
fn a_position_that_is_not_stored_fails_the_run_and_loses_nothing(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let mut scn = naming_a_file(kind, "pos_refused", url);
        scn.rig.rebuilt(|rig| {
            rig.a_failed_run_may_leave(
                &[Leftover::OrphanPart, Leftover::FileLog, Leftover::CdcFlush],
                "the parts are committed before the position is stored, so they stay and are read again",
            )
        });
        scn.rig.run_ok();
        deliver(&mut scn, 1);
        let state = scn.rig.state_db(&[]);
        state.refuse_positions();
        scn.insert(2);
        scn.insert(3);
        scn.settle();
        let refused = scn.rig.run();
        state.take_positions();
        let said = String::from_utf8_lossy(&refused.stderr);
        assert!(
            !refused.status.success() && said.contains("injected cdc_position update failure"),
            "{said}"
        );
        scn.rig.run_ok();
        let mut ids = delivered(kind, &scn.rig.out_dir());
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids, [1, 2, 3]);
    });
}

/// A new stream beside one whose config is gone, on its server and its state and into the same destination as written, starts at its own beginning.
fn a_new_stream_beside_a_dead_one_starts_on_its_own(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    let scratch = ScratchStateDb::new("cdcbeside");
    for on_file in [true, false] {
        let shared = tempfile::tempdir().expect("a place both streams share");
        let url = match on_file {
            true => format!("sqlite:{}", shared.path().join("state.db").display()),
            false => scratch.url(),
        };
        let into = shared.path().join("{export}");
        let beside_it = |label: &str| {
            let mut scn = naming_a_file(kind, label, Some(url.clone()));
            scn.rig.rebuilt(|rig| rig.dest_path(into.clone()));
            scn
        };
        let mut dead = beside_it("pos_dead");
        dead.rig.run_ok();
        deliver(&mut dead, 1);
        std::fs::remove_file(dead.rig.config_path()).expect("the config of a stream nobody reads");
        let mut new = beside_it("pos_new");
        new.rig.run_ok();
        deliver(&mut new, 2);
        deliver(&mut new, 3);
        let out = shared.path().join(new.rig.export_name());
        assert_eq!(delivered(kind, &out), [2, 3], "{kind:?}, {url}");
    }
}

/// With the whole state gone, its files or its database, the manifests say the stream was read: a changes-only stream stops until it is told to start over, and PostgreSQL goes on from its slot.
fn a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    let [first, empty] = ["cdcgone", "cdcnew"].map(ScratchStateDb::new);
    for own in [false, true] {
        if !own && not_sqlite_state("the file of a SQLite state") {
            continue;
        }
        let mut scn = naming_a_file(kind, "pos_state_gone", own.then(|| first.url()));
        scn.rig.rebuilt(|rig| {
            rig.export_named("a_stream_not_named_like_its_table")
                .no_oracle("the gap is accepted below, and the ids are read there")
        });
        scn.rig.run_ok();
        deliver(&mut scn, 1);
        if own {
            scn.rig.rebuilt(|rig| rig.on_state(empty.url()));
        } else {
            let state = scn.rig.config_path().with_file_name(".rivet_state.db");
            for end in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(beside(&state, end));
            }
        }
        scn.insert(2);
        scn.settle();
        let out = scn.rig.out_dir();
        if kind == SourceType::Postgres {
            scn.rig.run_ok();
            assert_eq!(delivered(kind, &out), [1, 2], "the slot held it");
            continue;
        }
        for _ in 0..2 {
            let want = Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
            assert_refused(&scn.rig.run(), want);
            assert_eq!(delivered(kind, &out), [1]);
        }
        let reset = scn
            .rig
            .cli(&["state", "reset", "--export", scn.rig.export_name()]);
        assert!(
            reset.status.success(),
            "{}",
            String::from_utf8_lossy(&reset.stderr)
        );
        scn.rig.run_ok();
        deliver(&mut scn, 3);
        let after = if kind == SourceType::Mssql {
            vec![1, 1, 2, 3]
        } else {
            vec![1, 3]
        };
        let mut ids = delivered(kind, &out);
        ids.sort_unstable();
        assert_eq!(ids, after, "what starts over starts where its server says");
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_position_survives_the_upgrade_and_the_way_back_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_position_survives_the_upgrade_and_the_way_back(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_position_survives_the_upgrade_and_the_way_back_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_position_survives_the_upgrade_and_the_way_back(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_position_survives_the_upgrade_and_the_way_back_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_position_survives_the_upgrade_and_the_way_back(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_position_survives_the_upgrade_and_the_way_back_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_position_survives_the_upgrade_and_the_way_back(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_position_survives_the_upgrade_and_the_way_back_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_position_survives_the_upgrade_and_the_way_back(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_while_the_position_is_moved_costs_nothing_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stop_while_the_position_is_moved_costs_nothing(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_while_the_position_is_moved_costs_nothing_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stop_while_the_position_is_moved_costs_nothing(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_while_the_position_is_moved_costs_nothing_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stop_while_the_position_is_moved_costs_nothing(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_while_the_position_is_moved_costs_nothing_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stop_while_the_position_is_moved_costs_nothing(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stop_while_the_position_is_moved_costs_nothing_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stop_while_the_position_is_moved_costs_nothing(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_edited_stream_goes_on_from_its_position_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_edited_stream_goes_on_from_its_position(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_edited_stream_goes_on_from_its_position_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_edited_stream_goes_on_from_its_position(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_edited_stream_goes_on_from_its_position_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_edited_stream_goes_on_from_its_position(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_edited_stream_goes_on_from_its_position_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_edited_stream_goes_on_from_its_position(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_edited_stream_goes_on_from_its_position_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_edited_stream_goes_on_from_its_position(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_new_stream_beside_a_dead_one_starts_on_its_own_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_new_stream_beside_a_dead_one_starts_on_its_own(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_new_stream_beside_a_dead_one_starts_on_its_own_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_new_stream_beside_a_dead_one_starts_on_its_own(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_new_stream_beside_a_dead_one_starts_on_its_own_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_new_stream_beside_a_dead_one_starts_on_its_own(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_new_stream_beside_a_dead_one_starts_on_its_own_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_new_stream_beside_a_dead_one_starts_on_its_own(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_new_stream_beside_a_dead_one_starts_on_its_own_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_new_stream_beside_a_dead_one_starts_on_its_own(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_variable_of_the_checkpoint_keeps_its_values_apart_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_variable_of_the_checkpoint_keeps_its_values_apart(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_variable_of_the_checkpoint_keeps_its_values_apart_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_variable_of_the_checkpoint_keeps_its_values_apart(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_variable_of_the_checkpoint_keeps_its_values_apart_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_variable_of_the_checkpoint_keeps_its_values_apart(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_variable_of_the_checkpoint_keeps_its_values_apart_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_variable_of_the_checkpoint_keeps_its_values_apart(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_variable_of_the_checkpoint_keeps_its_values_apart_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_variable_of_the_checkpoint_keeps_its_values_apart(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_that_comes_back_goes_on_from_the_last_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_value_that_comes_back_goes_on_from_the_last(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_that_comes_back_goes_on_from_the_last_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_value_that_comes_back_goes_on_from_the_last(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_that_comes_back_goes_on_from_the_last_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_value_that_comes_back_goes_on_from_the_last(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_that_comes_back_goes_on_from_the_last_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_value_that_comes_back_goes_on_from_the_last(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_that_comes_back_goes_on_from_the_last_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_value_that_comes_back_goes_on_from_the_last(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn any_host_goes_on_from_the_position_in_the_state_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    any_host_goes_on_from_the_position_in_the_state(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn any_host_goes_on_from_the_position_in_the_state_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    any_host_goes_on_from_the_position_in_the_state(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn any_host_goes_on_from_the_position_in_the_state_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    any_host_goes_on_from_the_position_in_the_state(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn any_host_goes_on_from_the_position_in_the_state_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    any_host_goes_on_from_the_position_in_the_state(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn any_host_goes_on_from_the_position_in_the_state_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    any_host_goes_on_from_the_position_in_the_state(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_position_that_is_not_stored_fails_the_run_and_loses_nothing_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_position_that_is_not_stored_fails_the_run_and_loses_nothing(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_position_that_is_not_stored_fails_the_run_and_loses_nothing_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_position_that_is_not_stored_fails_the_run_and_loses_nothing(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_position_that_is_not_stored_fails_the_run_and_loses_nothing_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_position_that_is_not_stored_fails_the_run_and_loses_nothing(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_position_that_is_not_stored_fails_the_run_and_loses_nothing_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_position_that_is_not_stored_fails_the_run_and_loses_nothing(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_position_that_is_not_stored_fails_the_run_and_loses_nothing_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_position_that_is_not_stored_fails_the_run_and_loses_nothing(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_whose_state_is_gone_stops_or_goes_on_from_its_slot(SourceType::Mongo)
}

// @generated end

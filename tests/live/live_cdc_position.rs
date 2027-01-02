//! Where a CDC stream goes on from: the position its state keeps, over an upgrade and back, a stop while it is moved, an edited config, a state that is lost and a state that takes no position.

use crate::common::need::*;
use crate::common::position;
use crate::common::*;
use crate::live_cdc::cdc_trio;
use crate::live_cdc_axis::{delivered, id_and_value};
use crate::live_sabotage::not_sqlite_state;
use rivet::config::SourceType;
use rivet::config::capability::EngineCapabilities as _;
use std::path::{Path, PathBuf};

/// A stream of `kind` whose config names a checkpoint file beside it, as one written for an older release does, on the state `url` names.
fn naming_a_file(kind: SourceType, label: &str, url: Option<String>) -> CdcScenario {
    let mut scn = keeping_no_file(kind, label, url);
    scn.rig.rebuilt(|rig| rig.relative_checkpoint("cdc.ckpt"));
    scn
}

/// A stream of `kind` whose config names no checkpoint, on the state `url` names.
fn keeping_no_file(kind: SourceType, label: &str, url: Option<String>) -> CdcScenario {
    CdcScenario::seeded(kind, label, 0, &|mut rig, _| {
        let lines = rig.take_cdc_lines();
        let others = lines.iter().filter(|line| *line != "__CKPT__");
        let rig = others.fold(rig, |rig, line| rig.cdc_line(line));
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

/// Whether `scn`, which names no checkpoint and delivers to a local folder, may not run on the state `url` names: hosts may share that one, and only a server that holds the log tells them apart. The run stops then before it reads.
fn no_host_is_told_apart(kind: SourceType, scn: &CdcScenario, url: Option<&str>) -> bool {
    let one_host = url.is_none() && state_url_under_test().is_none();
    if one_host || kind.pins_log_for_reader() {
        return false;
    }
    assert_refused(
        &scn.rig.cli_env(&["run"], &[("D", "a"), ("R", "eu")]),
        Refused::by_code("RIVET_CONFIG_MODE_SETTING_INVALID", 1),
    );
    true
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

/// Row `id` is written and the stream is back at a place another one read past: where the server holds the log it stops and names `other` until it is told to start over, elsewhere it goes on from its own position.
fn deliver_again(kind: SourceType, scn: &mut CdcScenario, id: i64, other: &Path) {
    if kind.pins_log_for_reader() {
        let ran = scn.rig.cli(&["run"]);
        assert_eq!(ran.status.code(), Some(5), "{ran:?}");
        let said = String::from_utf8_lossy(&ran.stderr);
        assert!(said.contains("RIVET_SOURCE_CDC_LOG_GAP"), "{said}");
        assert!(said.contains(&other.display().to_string()), "{said}");
        let reset = ["state", "reset", "--export", scn.rig.export_name()];
        let reset = scn.rig.cli(&reset);
        assert!(reset.status.success(), "{reset:?}");
    }
    deliver(scn, id);
}

/// A stream whose export name, destination or server address is edited in its config goes on from the position it had. With the edits taken back it goes on from the one position the checkpoint it names has; where it names none a place that missed changes goes on from its own, so none is skipped, and a name put back in one place does so where hosts may share the state, as do a name and a place edited together.
fn an_edited_stream_goes_on_from_its_position(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let one_host = url.is_none() && state_url_under_test().is_none();
        for is_named in [true, false] {
            let mut scn = match is_named {
                true => naming_a_file(kind, "pos_edited", url.clone()),
                false => keeping_no_file(kind, "pos_edited", url.clone()),
            };
            let (one_for_places, one_for_names) = (is_named, is_named || one_host);
            scn.rig.rebuilt(|rig| {
                rig.no_oracle(
                    "the oracle names a stream by what this cell edits; the ids are read below",
                )
            });
            if !is_named && no_host_is_told_apart(kind, &scn, url.as_deref()) {
                continue;
            }
            scn.rig.run_ok();
            deliver(&mut scn, 1);
            let (first, named) = (scn.rig.out_dir(), scn.rig.export_name().to_string());
            let address = scn.rig.cdc_source_url().to_string();
            scn.insert(2);
            scn.rig.rebuilt(|rig| rig.export_named("renamed"));
            deliver(&mut scn, 3);
            assert_eq!(delivered(kind, &first), [1, 2, 3], "renamed");
            let second = first.with_file_name("second");
            scn.insert(4);
            scn.rig.rebuilt(|rig| rig.dest_path(second.clone()));
            let said = scn.rig.run_ok_capture();
            let stay = format!(
                "the changes delivered before this run stay in {}",
                first.display()
            );
            assert!(said.contains(&stay), "{kind:?}: {said}");
            deliver(&mut scn, 5);
            assert_eq!(delivered(kind, &second), [4, 5], "another destination");
            scn.insert(6);
            let url = address.replace("127.0.0.1", "localhost");
            scn.rig.rebuilt(|rig| rig.source_url(&url));
            deliver(&mut scn, 7);
            assert_eq!(delivered(kind, &second), [4, 5, 6, 7], "another address");
            assert_eq!(delivered(kind, &first), [1, 2, 3]);
            scn.insert(8);
            scn.rig.rebuilt(|rig| rig.dest_path(first.clone()));
            deliver(&mut scn, 9);
            scn.insert(10);
            scn.rig.rebuilt(|rig| rig.source_url(&address));
            if one_for_places {
                deliver(&mut scn, 11);
            } else {
                deliver_again(kind, &mut scn, 11, &second);
            }
            let sorted = || {
                let mut ids = delivered(kind, &first);
                ids.sort_unstable();
                ids
            };
            let mut back: Vec<i64> = vec![1, 2, 3, 8, 9, 10, 11];
            let pinned = kind.pins_log_for_reader();
            if !one_for_places && !pinned {
                back.extend(4..10);
            }
            back.sort_unstable();
            assert_eq!(sorted(), back, "the place and the address taken back");
            scn.insert(12);
            scn.rig.rebuilt(|rig| rig.export_named(&named));
            if one_for_names {
                deliver(&mut scn, 13);
            } else {
                deliver_again(kind, &mut scn, 13, &first);
            }
            back.extend([12, 13]);
            if !one_for_names && !pinned {
                back.extend(2..12);
            }
            back.sort_unstable();
            assert_eq!(sorted(), back, "every edit taken back");
            assert_eq!(delivered(kind, &second), [4, 5, 6, 7]);
            let third = first.with_file_name("third");
            scn.insert(14);
            scn.rig
                .rebuilt(|rig| rig.export_named("both").dest_path(third.clone()));
            deliver(&mut scn, 15);
            let from = if one_for_names || pinned { 14 } else { 12 };
            let both: Vec<i64> = (from..16).collect();
            assert_eq!(delivered(kind, &third), both, "a name and a place");
        }
    });
}

/// One config read into two places by a variable is two streams, each with a slot of its own where the server holds the log: an edit elsewhere in the file, or one that adds a variable to the place, moves neither onto the position of the other.
fn two_values_of_a_variable_are_two_streams(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let mut scn = naming_a_file(kind, "pos_var", url.clone());
        let places = ["rivet_var_a", "rivet_var_b"].map(unique_name);
        let [a, b] = places.each_ref().map(String::as_str);
        let _slots = (kind == SourceType::Postgres).then(|| [a, b].map(Slot::new));
        let out = scn.rig.out_dir();
        scn.rig.rebuilt(|mut rig| {
            let lines = rig.take_cdc_lines();
            let rig = rig.dest_path(out.join("${D}"));
            lines
                .iter()
                .filter(|line| !line.starts_with("checkpoint") && *line != "__CKPT__")
                .fold(rig, |rig, line| match line.starts_with("slot: ") {
                    true => rig.cdc_line("slot: \"${D}\""),
                    false => rig.cdc_line(line),
                })
        });
        let run = |scn: &CdcScenario, place: &str| {
            let ran = scn.rig.cli_env(&["run"], &[("D", place), ("R", "eu")]);
            assert!(ran.status.success(), "{kind:?}, {place}: {ran:?}");
        };
        let edit = |scn: &mut CdcScenario, said: &str| {
            scn.rig.rebuilt(|rig| rig.export_line(&format!("# {said}")));
        };
        if no_host_is_told_apart(kind, &scn, url.as_deref()) {
            return;
        }
        run(&scn, a);
        edit(&mut scn, "one");
        run(&scn, b);
        for (id, place) in (1..).zip([a, b, a, b, b]) {
            scn.insert(id);
            scn.settle();
            run(&scn, place);
        }
        edit(&mut scn, "two");
        for place in [a, b] {
            run(&scn, place);
            let ids = delivered(kind, &out.join(place));
            assert_eq!(ids, [1, 2, 3, 4, 5], "{kind:?}, {place}");
        }
        scn.insert(6);
        scn.settle();
        run(&scn, b);
        scn.rig
            .rebuilt(|rig| rig.dest_path(out.join("${R}").join("${D}")));
        scn.insert(7);
        scn.settle();
        for place in [a, b] {
            run(&scn, place);
            let edited = delivered(kind, &out.join("eu").join(place));
            let ids = [delivered(kind, &out.join(place)), edited].concat();
            assert_eq!(ids, [1, 2, 3, 4, 5, 6, 7], "{kind:?}, {place}, edited");
        }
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
        let other = out.join(b).display().to_string();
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

/// Two exports over one table in a config whose variable a run is given by `--param`, so nothing else can load it: each goes on from its own position and delivers every change.
fn two_exports_of_a_config_with_a_param_are_two_streams(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let mut scn = naming_a_file(kind, "pos_param", url);
        let slot = unique_name("rivet_param_slot");
        let _slot = (kind == SourceType::Postgres).then(|| Slot::new(slot.clone()));
        let (one, two) = (scn.rig.export_name().to_string(), "two");
        let out = scn.rig.out_dir_for(two);
        scn.rig.rebuilt(|mut rig| {
            let lines = rig.take_cdc_lines();
            let table = rig.cdc_table().to_string();
            let of_two = lines.iter().map(|line| match line.split_once(':') {
                Some(("slot", _)) => format!("slot: {slot}"),
                Some(("server_id", id)) => format!("server_id: {id}1"),
                Some(("checkpoint", _)) => "checkpoint: ./ck_two".to_string(),
                Some(_) => line.clone(),
                None => "checkpoint: ./ck_two".to_string(),
            });
            let of_two: Vec<String> = of_two.collect();
            let of_two: Vec<&str> = of_two.iter().map(String::as_str).collect();
            let rig = rig.dest_path(out.join("${V}/{export}"));
            lines
                .iter()
                .fold(rig, |rig, line| rig.cdc_line(line))
                .also_cdc_export(two, &table, &of_two)
                .also_export_dest_suffix("${V}/{export}")
        });
        let from_the_first = kind == SourceType::Mssql;
        if from_the_first {
            scn.insert(1);
            scn.settle();
        }
        for last in [false, true] {
            for export in [one.as_str(), two] {
                let ran = scn.rig.cli(&["run", "--export", export, "--param", "V=v1"]);
                assert!(ran.status.success(), "{kind:?}, {export}: {ran:?}");
            }
            if !last {
                scn.insert(2);
                scn.settle();
            }
        }
        let every: &[i64] = if from_the_first { &[1, 2] } else { &[2] };
        for export in [one.as_str(), two] {
            let ids = delivered(kind, &out.join("v1").join(export));
            assert_eq!(ids, every, "{kind:?}, {export}");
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

/// Hosts with one config at one path, one PostgreSQL state and a checkpoint file each, a variable names the place of each: upgraded from 0.35, every host gets each change, also where a run gives the place a value of its own, and one more host that joins them starts only once it is told to, as it may be one of them on a new disk.
fn hosts_that_share_a_state_read_apart(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    let scratch = ScratchStateDb::new("cdchosts");
    let mut scn = naming_a_file(kind, "pos_hosts", Some(scratch.url()));
    let out = scn.rig.out_dir();
    let [h1, h2, h3] = ["h1", "h2", "h3"].map(unique_name);
    let _slots =
        [&h1, &h2, &h3].map(|host| (kind == SourceType::Postgres).then(|| Slot::new(host.clone())));
    scn.rig.rebuilt(|mut rig| {
        let lines = rig.take_cdc_lines();
        let lines = lines.iter().map(|line| match line.split_once(':') {
            Some(("slot", _)) => "slot: '${V}'".to_string(),
            Some(_) | None => line.clone(),
        });
        let lines: Vec<String> = lines.collect();
        let rig = rig.dest_path(out.join("${V}").join("${RUN}"));
        lines.iter().fold(rig, |rig, line| rig.cdc_line(line))
    });
    let Some(old) = scn.rig.as_previous_release() else {
        return;
    };
    let file = scn.rig.checkpoint();
    let mark = beside(&file, ".stream");
    let mut runs = 0;
    let mut on = |rig: &Rig, host: &str, args: &[&str]| {
        runs += 1;
        let own = [&file, &mark].map(|of| (of, beside(of, host)));
        for (of, kept) in &own {
            let _ = std::fs::rename(kept, of);
        }
        let run = format!("r{runs}");
        let ran = rig.cli_env(args, &[("V", host), ("RUN", &run)]);
        for (of, kept) in &own {
            let _ = std::fs::rename(of, kept);
        }
        ran
    };
    let mut run = |rig: &Rig, host: &str| {
        let ran = on(rig, host, &["run"]);
        assert!(ran.status.success(), "{kind:?}, {host}: {ran:?}");
    };
    scn.insert(0);
    scn.settle();
    for host in [&h1, &h2] {
        run(&old, host);
    }
    for (id, host) in (1..).zip([&h1, &h2]) {
        scn.insert(id);
        scn.settle();
        run(&scn.rig, host);
    }
    if !kind.pins_log_for_reader() {
        let joins = on(&scn.rig, &h3, &["run"]);
        assert_refused(
            &joins,
            Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5),
        );
        let reset = ["state", "reset", "--export", scn.rig.export_name()];
        let reset = on(&scn.rig, &h3, &reset);
        assert!(reset.status.success(), "{kind:?}: {reset:?}");
    }
    let mut run = |rig: &Rig, host: &str| {
        let ran = on(rig, host, &["run"]);
        assert!(ran.status.success(), "{kind:?}, {host}: {ran:?}");
    };
    run(&scn.rig, &h3);
    scn.insert(3);
    scn.settle();
    for (id, host) in (4..).zip([&h1, &h2, &h3]) {
        scn.insert(id);
        scn.settle();
        run(&scn.rig, host);
    }
    for (host, every) in [(&h1, 1..=4), (&h2, 1..=5), (&h3, 3..=6)] {
        let runs = (1..=runs).map(|run| out.join(host).join(format!("r{run}")));
        let ids: Vec<i64> = runs.flat_map(|place| delivered(kind, &place)).collect();
        let got: Vec<i64> = every.clone().filter(|id| ids.contains(id)).collect();
        let every: Vec<i64> = every.collect();
        assert_eq!(got, every, "{kind:?}: {host} misses some of {ids:?}");
    }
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
            !refused.status.success() && said.contains("injected cdc_position insert failure"),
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

/// Two streams of one config joined into one under the name of the first, which stands further in the log: the changes the second had not read are delivered, and PostgreSQL, where each stream has its own slot, stops until it is told to start over.
fn a_table_that_joins_a_stream_brings_its_position(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let mut trio = cdc_trio(kind, "cdc_joined");
        let shared = tempfile::tempdir().expect("a place both streams share");
        let [a, b, _] = &trio.names;
        let pinned = kind == SourceType::Postgres;
        let second = unique_name("rivet_joined_slot");
        let _slot = pinned.then(|| Slot::new(second.clone()));
        let mut rig = trio.rig.dest_path(shared.path().join("{export}"));
        let shares = url.is_some() || state_url_under_test().is_some();
        if let Some(url) = url {
            rig = rig.on_state(url);
        }
        let own = rig.take_cdc_lines();
        let of_second = |line: &String| match line.starts_with("slot: ") {
            true => format!("slot: {second}"),
            false => line.clone(),
        };
        let reads = |rig: &mut Rig, name: &str, tables: &[&str]| {
            rig.rebuilt(|mut rig| {
                rig.take_cdc_lines();
                let lines = own.iter().map(|line| match name {
                    "two" => of_second(line),
                    _ => line.clone(),
                });
                let rig = rig.export_named(name).tables(tables);
                let rig = lines.fold(rig, |rig, line| rig.cdc_line(&line));
                match shares && !pinned {
                    true => rig.cdc_line(&format!("checkpoint: ./ck_{name}")),
                    false => rig,
                }
            });
        };
        let alone = shared.path().join("one");
        let ids = |of: &Path| {
            let (key, value) = id_and_value(kind);
            let pairs = Warehouse::declared_pairs(of, key, value, false);
            let ids = pairs.into_iter().map(|(id, _)| id);
            ids.collect::<std::collections::BTreeSet<i64>>()
        };
        for table in [a, b] {
            (trio.exec)(table, Churn::Insert(0));
        }
        for (name, table) in [("two", b), ("one", a)] {
            reads(&mut rig, name, &[table]);
            rig.run_ok();
        }
        for table in [a, b] {
            (trio.exec)(table, Churn::Insert(1));
        }
        rig.run_ok();
        reads(&mut rig, "one", &[a, b]);
        if pinned {
            for _ in 0..2 {
                let refused = rig.run_args(&[]);
                assert_refused(&refused, Refused::by_code("RIVET_SOURCE_CDC_LOG_GAP", 5));
            }
            let reset = rig.cli(&["state", "reset", "--export", "one"]);
            assert!(reset.status.success(), "{reset:?}");
        }
        rig.run_ok();
        for table in [a, b] {
            (trio.exec)(table, Churn::Insert(2));
        }
        rig.run_ok();
        let of_a = &ids(&alone) | &ids(&alone.join(a));
        assert_eq!(of_a, [1, 2].into(), "{kind:?}: the first stream's table");
        let of_b = if pinned { vec![2] } else { vec![1, 2] };
        assert_eq!(
            ids(&alone.join(b)),
            of_b.into_iter().collect(),
            "{kind:?}: the joined table"
        );
    });
}

/// `lines` as the rig takes them.
fn borrowed(lines: &[String]) -> Vec<&str> {
    lines.iter().map(String::as_str).collect()
}

/// One table of a stream moves to an export of its own, into a place of its own, and the stream keeps its name: whichever of the two runs first, the changes since the stream last read the table are delivered, and PostgreSQL, where the new export has its own slot, stops until it is told to start over. Then the new export gets another name and another place in one edit, and goes on.
fn a_table_moved_out_of_a_stream_brings_its_position(kind: SourceType) {
    needs_stream::<PostgresState>(kind);
    each_state(|url| {
        let mut trio = cdc_trio(kind, "cdc_moved");
        let [a, b, _] = &trio.names;
        let pinned = kind == SourceType::Postgres;
        let second = unique_name("rivet_moved_slot");
        let _slot = pinned.then(|| Slot::new(second.clone()));
        let order = match url.is_some() {
            true => ["shop", "moved"],
            false => ["moved", "shop"],
        };
        let mut rig = trio.rig.export_named("shop").tables(&[a, b]);
        let shares = (url.is_some() || state_url_under_test().is_some()) && !pinned;
        if let Some(url) = url {
            rig = rig.on_state(url);
        }
        if shares {
            rig = rig.cdc_line("checkpoint: ./ck_shop");
        }
        for id in 0..3 {
            for table in [a, b] {
                (trio.exec)(table, Churn::Insert(id));
            }
            if id < 2 {
                rig.run_ok();
            }
        }
        let mut cdc_of_moved = Vec::new();
        rig.rebuilt(|mut rig| {
            let lines = rig.take_cdc_lines();
            let of_moved = lines.iter().filter_map(|line| match line.split_once(": ") {
                Some(("slot", _)) => Some(format!("slot: {second}")),
                Some(("server_id", _)) | None => None,
                Some(_) => Some(line.clone()),
            });
            let mut of_moved: Vec<String> = of_moved.collect();
            if kind == SourceType::Mysql {
                of_moved.push(format!("server_id: {}", server_id_for(b)));
            }
            if shares {
                of_moved.retain(|line| !line.starts_with("checkpoint"));
                of_moved.push("checkpoint: ./ck_moved".to_string());
            }
            let rig = rig
                .tables(&[a])
                .also_cdc_export("moved", b, &borrowed(&of_moved));
            cdc_of_moved = of_moved;
            lines.iter().fold(rig, |rig, line| rig.cdc_line(line))
        });
        let run = |rig: &Rig, name: &str| {
            let ran = rig.run_args(&["--export", name]);
            assert!(ran.status.success(), "{kind:?}, {name}: {ran:?}");
        };
        for name in order {
            if pinned && name == "moved" {
                for _ in 0..2 {
                    let refused = rig.run_args(&["--export", name]);
                    assert_refused(&refused, Refused::by_code("RIVET_SOURCE_CDC_LOG_GAP", 5));
                }
                let reset = rig.cli(&["state", "reset", "--export", name]);
                assert!(reset.status.success(), "{reset:?}");
            }
            run(&rig, name);
        }
        for table in [a, b] {
            (trio.exec)(table, Churn::Insert(3));
        }
        for name in order {
            run(&rig, name);
        }
        for table in [a, b] {
            (trio.exec)(table, Churn::Insert(4));
        }
        rig.rebuilt(|rig| {
            let rig = rig.without_other_exports();
            rig.also_cdc_export("placed", b, &borrowed(&cdc_of_moved))
        });
        for name in ["placed", "shop"] {
            run(&rig, name);
        }
        let ids = |of: &Path| {
            let (key, value) = id_and_value(kind);
            let pairs = Warehouse::declared_pairs(of, key, value, false);
            pairs.into_iter().map(|(id, _)| id).collect::<Vec<i64>>()
        };
        let sorted = |mut ids: Vec<i64>| {
            ids.sort_unstable();
            ids
        };
        let shop = rig.out_dir();
        let of_a = [ids(&shop), ids(&shop.join(a))].concat();
        assert_eq!(sorted(of_a), [1, 2, 3, 4], "{kind:?}: the table that stays");
        let of_b = [
            ids(&shop.join(b)),
            ids(&rig.out_dir_for("moved")),
            ids(&rig.out_dir_for("placed")),
        ]
        .concat();
        let want = if pinned {
            vec![1, 3, 4]
        } else {
            vec![1, 2, 3, 4]
        };
        assert_eq!(sorted(of_b), want, "{kind:?}: the table that moved");
    });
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
fn a_table_that_joins_a_stream_brings_its_position_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_table_that_joins_a_stream_brings_its_position(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_that_joins_a_stream_brings_its_position_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_table_that_joins_a_stream_brings_its_position(SourceType::Mysql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_that_joins_a_stream_brings_its_position_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_table_that_joins_a_stream_brings_its_position(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_that_joins_a_stream_brings_its_position_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_table_that_joins_a_stream_brings_its_position(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_moved_out_of_a_stream_brings_its_position_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_table_moved_out_of_a_stream_brings_its_position(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_moved_out_of_a_stream_brings_its_position_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_table_moved_out_of_a_stream_brings_its_position(SourceType::Mysql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_moved_out_of_a_stream_brings_its_position_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_table_moved_out_of_a_stream_brings_its_position(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_table_moved_out_of_a_stream_brings_its_position_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_table_moved_out_of_a_stream_brings_its_position(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn two_values_of_a_variable_are_two_streams_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    two_values_of_a_variable_are_two_streams(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn two_values_of_a_variable_are_two_streams_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    two_values_of_a_variable_are_two_streams(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn two_values_of_a_variable_are_two_streams_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    two_values_of_a_variable_are_two_streams(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn two_values_of_a_variable_are_two_streams_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    two_values_of_a_variable_are_two_streams(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn two_values_of_a_variable_are_two_streams_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    two_values_of_a_variable_are_two_streams(SourceType::Mongo)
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
fn two_exports_of_a_config_with_a_param_are_two_streams_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    two_exports_of_a_config_with_a_param_are_two_streams(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn two_exports_of_a_config_with_a_param_are_two_streams_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    two_exports_of_a_config_with_a_param_are_two_streams(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn two_exports_of_a_config_with_a_param_are_two_streams_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    two_exports_of_a_config_with_a_param_are_two_streams(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn two_exports_of_a_config_with_a_param_are_two_streams_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    two_exports_of_a_config_with_a_param_are_two_streams(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn two_exports_of_a_config_with_a_param_are_two_streams_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    two_exports_of_a_config_with_a_param_are_two_streams(SourceType::Mongo)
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
fn hosts_that_share_a_state_read_apart_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    hosts_that_share_a_state_read_apart(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn hosts_that_share_a_state_read_apart_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    hosts_that_share_a_state_read_apart(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn hosts_that_share_a_state_read_apart_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    hosts_that_share_a_state_read_apart(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn hosts_that_share_a_state_read_apart_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    hosts_that_share_a_state_read_apart(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn hosts_that_share_a_state_read_apart_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    hosts_that_share_a_state_read_apart(SourceType::Mongo)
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

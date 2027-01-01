//! `rivet load` of an export that delivers only what changed, over a warehouse that no longer holds its table: dropped, looked for in another database, or emptied.

use crate::common::need::Needs;
use crate::common::*;
use crate::live_load_missing_part::{Pipeline, into_a_new_prefix};
use rivet::config::SourceType;
use std::any::Any;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

const BUCKET: &str = "rivet-qa-load-tables";
const REBASELINE: Refused<'_> = Refused::by_code("RIVET_LOAD_REBASELINE_OVER_CHANGES", 5);
const CONFLICT: Refused<'_> = Refused::by_code("RIVET_LOAD_TARGET_OBJECT_CONFLICT", 5);
const MISSING: Refused<'_> = Refused::by_code("RIVET_LOAD_TARGET_MISSING", 5);
const NOT_RIVETS: Refused<'_> = Refused::by_code("RIVET_LOAD_TARGET_NOT_RIVETS", 5);
/// Rows each round finds new at the source.
const ROUND: i64 = 20;

/// Where an export reads its rows from, and how it is told to deliver the whole table again.
pub(crate) enum Feed {
    Batch(SqlEngine, Rig),
    Resume(MongoTest, Rig),
    Stream(CdcScenario),
}

/// The files the runs of a batch export staged, by object name.
pub(crate) type Files = Rc<RefCell<BTreeMap<String, Vec<u8>>>>;

/// One export into ClickHouse whose later runs carry only what changed.
pub(crate) struct Served {
    pub(crate) w: Warehouse,
    pub(crate) feed: Feed,
    pub(crate) table: String,
    last: i64,
    /// Whether the export reads by key pages, so a run can stop between two of them.
    paged: bool,
    /// Whether that stop is walked for this export.
    stoppable: bool,
    /// Whether the next run stops after its first page and is run again.
    stops_once: bool,
    pub(crate) files: Files,
    _source: Option<Box<dyn Any>>,
}

impl Served {
    /// An `incremental` export of `kind`, in a cell that runs on `N` too.
    pub(crate) fn incremental_export<N: Needs>(kind: SourceType) -> Option<Served> {
        Served::batch_export::<N>(kind, |e, rig| Pipeline::Incremental.stage(e, rig))
    }

    /// A `keyset_incremental` export of `kind` in pages of half a round, read by `parallel` workers.
    pub(crate) fn keyset_export(kind: SourceType, parallel: &str) -> Option<Served> {
        let lines = [
            "chunk_by_key: id",
            "chunk_size: 10",
            "chunk_checkpoint: true",
            "keyset_incremental: true",
            parallel,
        ];
        let mut served =
            Served::batch_export::<()>(kind, |e, rig| e.staged(rig, "chunked", &lines))?;
        served.paged = true;
        served.stoppable = parallel == "parallel: 1";
        Some(served)
    }

    /// A batch export of `kind` staged by `stage`, in a cell that runs on `N` too.
    pub(crate) fn batch_export<N: Needs>(
        kind: SourceType,
        stage: impl FnOnce(SqlEngine, Rig) -> Rig,
    ) -> Option<Served> {
        WarehouseKind::ClickHouse.needs_source::<N>(kind);
        ensure_gcs_bucket(BUCKET);
        let e = match LiveSource::of(kind) {
            LiveSource::Sql(e) => e,
            LiveSource::Mongo => panic!("a MongoDB batch export is fed by `Served::mongo_export`"),
        };
        let w = Warehouse::of(WarehouseKind::ClickHouse, "gonetab")?;
        let (table, source) = e.range_table("gonetab");
        let rig = w.shape(stage(e, e.rig(&table)), key_of(e));
        Some(Served::of_feed(w, Feed::Batch(e, rig), table, Some(source)))
    }

    /// A MongoDB `resume: true` export, which reads only the documents past its last `_id`.
    pub(crate) fn resume_export<N: Needs>() -> Option<Served> {
        let mut served = Served::mongo_export::<N>("page_size: 10, resume: true")?;
        served.paged = true;
        served.stoppable = true;
        Some(served)
    }

    /// A MongoDB batch export with the source options `options`, in a cell that runs on `N` too.
    pub(crate) fn mongo_export<N: Needs>(options: &str) -> Option<Served> {
        WarehouseKind::ClickHouse.needs_source::<N>(SourceType::Mongo);
        ensure_gcs_bucket(BUCKET);
        let w = Warehouse::of(WarehouseKind::ClickHouse, "gonetab")?;
        let (db, coll) = (unique_name("gonetab"), unique_name("gonetab"));
        let url = mongo_url(SourceType::Mongo, &db);
        let source = MongoCollection {
            db: MongoTest::connect_url(&url, &db),
            name: coll.clone(),
        };
        let rig = Rig::mongo_batch(&coll).source_url(&url).mongo(options);
        let rig = w.shape(rig, "_id");
        let documents = MongoTest::connect_url(&url, &db);
        documents.create_empty_collection(&coll);
        let feed = Feed::Resume(documents, rig);
        Some(Served::of_feed(w, feed, coll, Some(Box::new(source))))
    }

    /// A change stream of `kind` with its baseline, in a cell that runs on `N` too.
    pub(crate) fn stream_export<N: Needs>(kind: SourceType) -> Option<Served> {
        Served::stream_export_beside::<N>(kind, "")
    }

    /// [`Served::stream_export`] over a SQL table with the column definitions `more` after `(id, v)`.
    pub(crate) fn stream_export_beside<N: Needs>(kind: SourceType, more: &str) -> Option<Served> {
        WarehouseKind::ClickHouse.needs_stream::<N>(kind);
        ensure_gcs_bucket(BUCKET);
        let w = Warehouse::of(WarehouseKind::ClickHouse, "gonetab")?;
        let shape = |rig: Rig, pk: &str| w.shape(rig.cdc("initial: snapshot"), pk);
        let scn = CdcScenario::seeded_beside(kind, "gonetab", ROUND, more, &shape);
        scn.settle();
        let table = scn.table.clone();
        let mut served = Served::of_feed(w, Feed::Stream(scn), table, None);
        served.last = ROUND;
        Some(served)
    }

    /// The export of `feed`, staged under a prefix of its own.
    fn of_feed(w: Warehouse, feed: Feed, table: String, source: Option<Box<dyn Any>>) -> Served {
        let mut served = Served {
            w,
            feed,
            table,
            last: 0,
            paged: false,
            stoppable: false,
            stops_once: false,
            files: Files::default(),
            _source: source,
        };
        served
            .export_rig_mut()
            .rebuilt(|r| r.dest_gcs(BUCKET, &unique_name("gonetab"), FAKE_GCS_ENDPOINT));
        served.load_home();
        served
    }

    pub(crate) fn export_rig(&self) -> &Rig {
        match &self.feed {
            Feed::Batch(_, rig) | Feed::Resume(_, rig) => rig,
            Feed::Stream(scn) => &scn.rig,
        }
    }

    pub(crate) fn export_rig_mut(&mut self) -> &mut Rig {
        match &mut self.feed {
            Feed::Batch(_, rig) | Feed::Resume(_, rig) => rig,
            Feed::Stream(scn) => &mut scn.rig,
        }
    }

    /// Add one round of rows at the source and export them; the first round of a paged export is one row, so the table's first key is also where that run ends.
    pub(crate) fn export_a_round(&mut self) {
        self.add_a_round();
        match self.feed {
            Feed::Batch(..) | Feed::Resume(..) => {
                let stops = std::mem::take(&mut self.stops_once);
                run_beside(&self.files, self.export_rig(), stops);
            }
            Feed::Stream(_) => self.export_rig().run_ok(),
        }
    }

    /// Add one round of rows at the source.
    pub(crate) fn add_a_round(&mut self) {
        let rows = match self.paged && self.last == 0 {
            true => 1,
            false => ROUND,
        };
        let ids = self.last + 1..=self.last + rows;
        self.last += rows;
        match &mut self.feed {
            Feed::Batch(e, _) => e.insert(&self.table, ids, 10, Some(1)),
            Feed::Resume(m, _) => m.append_objectid(&self.table, rows),
            Feed::Stream(scn) => {
                ids.for_each(|id| scn.insert(id));
                scn.settle();
            }
        }
    }

    /// The keys the source holds, sorted.
    pub(crate) fn source_keys(&mut self) -> Vec<String> {
        match &mut self.feed {
            Feed::Batch(..) => (1..=self.last).map(|k| k.to_string()).collect(),
            Feed::Resume(m, _) => m.ids(&self.table),
            Feed::Stream(scn) => {
                let pairs = scn.id_v_pairs().into_iter();
                pairs.map(|(k, _)| k.to_string()).collect()
            }
        }
    }

    /// The key column ClickHouse holds.
    pub(crate) fn key_column(&self) -> &'static str {
        match &self.feed {
            Feed::Batch(e, _) => key_of(*e),
            Feed::Resume(..) => "_id",
            Feed::Stream(scn) => scn.pk(),
        }
    }

    /// The table's name in the warehouse.
    pub(crate) fn landed(&self) -> String {
        match &self.feed {
            Feed::Batch(..) | Feed::Resume(..) => self.table.clone(),
            Feed::Stream(scn) => scn.landed(),
        }
    }

    /// The keys the database `db` serves from the table, sorted, a key served twice standing twice.
    pub(crate) fn served_by(&self, db: &str) -> Vec<String> {
        self.served_at(CLICKHOUSE_HTTP_URL.get(), db)
    }

    /// [`Served::served_by`] as the ClickHouse at `url` answers it.
    pub(crate) fn served_at(&self, url: &str, db: &str) -> Vec<String> {
        let key = self.key_column();
        let filter = match &self.feed {
            Feed::Batch(..) | Feed::Resume(..) => "",
            Feed::Stream(_) => "WHERE NOT __is_deleted",
        };
        let sql = format!(
            "SELECT toString({key}) AS k FROM {db}.{} {filter} ORDER BY length(k), k",
            self.landed()
        );
        clickhouse_run_sql_json_at(url, &sql)
            .iter()
            .map(|r| r["k"].as_str().expect("a key").to_string())
            .collect()
    }

    /// The `(id, v)` pairs of a change stream's source, sorted.
    pub(crate) fn source_pairs(&mut self) -> Vec<(i64, i64)> {
        match &mut self.feed {
            Feed::Stream(scn) => scn.id_v_pairs(),
            Feed::Batch(..) | Feed::Resume(..) => panic!("a change stream"),
        }
    }

    /// The live `(id, v)` pairs the database `db` serves from a change stream, sorted, a pair served twice standing twice.
    pub(crate) fn pairs_served_by(&self, db: &str) -> Vec<(i64, i64)> {
        let Feed::Stream(scn) = &self.feed else {
            panic!("a change stream");
        };
        let sql = format!(
            "SELECT toInt64({}) AS id, toInt64({}) AS v FROM {db}.{} WHERE NOT __is_deleted ORDER BY id, v",
            scn.pk(),
            scn.value(),
            scn.landed()
        );
        let int = |r: &serde_json::Value, c: &str| {
            let text = r[c].to_string();
            text.trim_matches('"').parse().expect("a number")
        };
        let rows = clickhouse_run_sql_json(&sql);
        rows.iter().map(|r| (int(r, "id"), int(r, "v"))).collect()
    }

    /// A load of a change stream graded by the key the source declares, after which `db` serves the source; the runs stay folded by `id`.
    fn load_under_the_source_key(&mut self, db: &str, id: &str) {
        self.export_rig_mut().rebuilt(Rig::keyed_by_the_source);
        self.w.load(self.export_rig());
        assert_eq!(self.pairs_served_by(db), self.source_pairs());
        self.export_rig_mut().rebuilt(|r| r.census_key(id));
    }

    /// Two rounds loaded into the cell's own database, each load removing the files it read.
    pub(crate) fn two_rounds_loaded(&mut self) {
        match self.last {
            0 => self.export_a_round(),
            _ => self.export_rig().run_ok(),
        }
        self.w.load(self.export_rig());
        self.export_a_round();
        self.w.load(self.export_rig());
        let db = self.w.database().to_string();
        assert_eq!(self.served_by(&db), self.source_keys(), "two loaded rounds");
        let staged = self.export_rig().fake_gcs_destination_names();
        let parts = staged.iter().filter(|n| n.ends_with(".parquet")).count();
        assert_eq!(parts, 0, "`cleanup_source` leaves no part: {staged:?}");
    }

    /// Point the export's `load:` at the database of `w`.
    fn load_into(&mut self, w: &Warehouse) {
        let key = self.key_column();
        aim(self.export_rig_mut(), w, key);
    }

    /// Point the export's `load:` at the cell's own database with the staged files kept.
    pub(crate) fn keep_staged_files(&mut self) {
        let line = (self.w).clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), self.key_column());
        self.export_rig_mut().replace_top_line("load:", &line);
    }

    /// Point the export's `load:` back at the cell's own database.
    pub(crate) fn load_home(&mut self) {
        let key = self.key_column();
        let rig = match &mut self.feed {
            Feed::Batch(_, rig) | Feed::Resume(_, rig) => rig,
            Feed::Stream(scn) => &mut scn.rig,
        };
        aim(rig, &self.w, key);
    }

    /// Delete the rows up to key `last` at the source.
    fn delete_at_the_source(&mut self, last: i64) {
        match &mut self.feed {
            Feed::Batch(e, _) => {
                let key = key_of(*e);
                e.exec(&format!("DELETE FROM {} WHERE {key} <= {last}", self.table));
            }
            Feed::Resume(m, _) => {
                let ids = m.ids(&self.table);
                for id in ids.iter().take(usize::try_from(last).expect("a count")) {
                    let id = mongodb::bson::oid::ObjectId::parse_str(id).expect("an ObjectId");
                    m.delete_bson_id(&self.table, id.into());
                }
            }
            Feed::Stream(scn) => {
                (1..=last).for_each(|id| scn.delete(id));
                scn.settle();
            }
        }
    }

    /// Delete the newest round of rows at the source.
    fn delete_the_last_round(&mut self) {
        let first = self.last - ROUND + 1;
        match &mut self.feed {
            Feed::Batch(e, _) => {
                let key = key_of(*e);
                e.exec(&format!(
                    "DELETE FROM {} WHERE {key} >= {first}",
                    self.table
                ));
            }
            Feed::Resume(m, _) => {
                let ids = m.ids(&self.table);
                let newest = ids.iter().rev();
                for id in newest.take(usize::try_from(ROUND).expect("a count")) {
                    let id = mongodb::bson::oid::ObjectId::parse_str(id).expect("an ObjectId");
                    m.delete_bson_id(&self.table, id.into());
                }
            }
            Feed::Stream(scn) => {
                (first..=self.last).for_each(|id| scn.delete(id));
                scn.settle();
            }
        }
    }

    /// The database `db` serves every key the source holds, once.
    fn assert_serves_the_source(&mut self, db: &str, when: &str) {
        assert_eq!(self.served_by(db), self.source_keys(), "{when}");
    }

    /// A load into `db`, which lacks the table: refused, and nothing is created.
    fn a_load_is_refused(&self, db: &str) {
        let out = self.export_rig().load_args_env(&[], &self.w.load_envs());
        assert_refused(&out, MISSING);
        assert_eq!(tables_of(db), Vec::<String>::new(), "a refusal makes none");
    }

    /// Take the field rivet 0.34 did not write out of every staged manifest.
    fn forget_where_runs_began(&mut self) {
        let (bucket, _) = self.export_rig().fake_gcs_destination();
        let mut told = 0;
        for (name, body) in self.files.borrow_mut().iter_mut() {
            if !name.contains("/manifest-") {
                continue;
            }
            let mut manifest: serde_json::Value = serde_json::from_slice(body).expect("a manifest");
            let read = manifest["source"]["extraction"].as_object_mut();
            told += i32::from(read.expect("a read").remove("from_first_key").is_some());
            *body = serde_json::to_vec(&manifest).expect("a manifest");
            fake_gcs_put(bucket, name, body);
        }
        assert_eq!(told, 2, "each run said where it began");
    }

    /// With one more round exported, `db` lacks the table: two loads refuse and create nothing, one more run changes nothing, and the printed way to deliver the whole table again does, for the next round too.
    fn a_new_round_is_refused_and_walked_out(&mut self, db: &str) {
        self.export_a_round();
        let (sentence, resets) = match &self.feed {
            Feed::Batch(..) | Feed::Resume(..) => ("run `rivet state reset -c <config>", true),
            Feed::Stream(_) => ("set a new `destination.prefix` for this export", false),
        };
        let envs = self.w.load_envs();
        let files = Rc::clone(&self.files);
        let (nothing, before) = (Vec::<String>::new(), || tables_of(db));
        self.export_rig_mut().refuses_twice_and_walks_out(
            &["load"],
            &envs,
            MISSING,
            vec![
                Remedy::wrong("runs the export again", Then::Refuses(MISSING), |r| {
                    assert_eq!(before(), nothing, "two refused loads create no table");
                    match resets {
                        true => run_beside(&files, r, false),
                        false => r.run_ok(),
                    }
                }),
                Remedy::new(sentence, Then::DeliversTheSource, |r| {
                    assert_eq!(before(), nothing, "no refused load creates a table");
                    match resets {
                        true => {
                            let out = r.cli(&["state", "reset", "--export", r.export_name()]);
                            assert!(out.status.success(), "state reset: {out:?}");
                            run_beside(&files, r, false);
                        }
                        false => {
                            into_a_new_prefix(r);
                            r.run_ok();
                        }
                    }
                })
                .in_place(),
            ],
        );
        assert_eq!(self.served_by(db), self.source_keys(), "the remedy's load");
        self.export_a_round();
        self.w.load(self.export_rig());
        assert_eq!(self.served_by(db), self.source_keys(), "the round after it");
        self.w.load(self.export_rig());
        assert_eq!(
            self.served_by(db),
            self.source_keys(),
            "an idle load after that"
        );
    }
}

/// Run `rig` with every file its earlier runs staged there while the oracle grades it: a cleaned-up file is put back for the run and gone after it. With `stops`, a run stopped after its first page comes before it.
pub(crate) fn run_beside(files: &Files, rig: &Rig, stops: bool) {
    let (bucket, prefix) = rig.fake_gcs_destination();
    let there = fake_gcs_names(bucket, &prefix);
    let mut files = files.borrow_mut();
    let gone: Vec<&String> = files.keys().filter(|n| !there.contains(n)).collect();
    for name in &gone {
        fake_gcs_put(bucket, name, &files[*name]);
    }
    if stops {
        let out = rig.run_with_env("RIVET_TEST_PANIC_AT", "after_keyset_page:1");
        assert!(!out.status.success(), "the injected panic stops the run");
    }
    rig.run_ok();
    for name in gone {
        assert_eq!(fake_gcs_delete_prefix(bucket, name), 1, "{name}");
    }
    let mut staged = fake_gcs_names(bucket, &prefix);
    staged.retain(|n| !n.ends_with("/manifest.json") && !n.ends_with("/_SUCCESS"));
    files.extend(
        staged
            .into_iter()
            .map(|n| (n.clone(), fake_gcs_bytes(bucket, &n))),
    );
}

/// Point `rig`'s `load:` at the database of `w`, with `cleanup_source: true` as `rivet init` writes it.
fn aim(rig: &mut Rig, w: &Warehouse, key: &str) {
    let line = w.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), key);
    rig.replace_top_line("load:", &line.replace(" }", ", cleanup_source: true }"));
}

/// The key column ClickHouse holds for a batch export of `e`.
pub(crate) fn key_of(e: SqlEngine) -> &'static str {
    match e.folds_upper() {
        true => "ID",
        false => "id",
    }
}

/// Every object of the ClickHouse database `db` with its identity and rows.
pub(crate) fn objects_of(db: &str) -> Vec<serde_json::Value> {
    clickhouse_run_sql_json(&format!(
        "SELECT name, toString(uuid) AS id, total_rows FROM system.tables WHERE database = '{db}' ORDER BY name"
    ))
}

/// Every table and view of the ClickHouse database `db`.
pub(crate) fn tables_of(db: &str) -> Vec<String> {
    clickhouse_run_sql_json(&format!(
        "SELECT name FROM system.tables WHERE database = '{db}' ORDER BY name"
    ))
    .iter()
    .map(|r| r["name"].as_str().expect("a name").to_string())
    .collect()
}

/// The export's table and change log are dropped in the warehouse.
fn a_dropped_table_stops_the_load(served: Option<Served>) {
    let Some(mut s) = served else { return };
    s.two_rounds_loaded();
    let db = s.w.database().to_string();
    for verb in ["DROP", "CREATE"] {
        clickhouse_run_sql_json(&format!("{verb} DATABASE {db}"));
    }
    s.a_load_is_refused(&db);
    s.stops_once = s.stoppable;
    s.a_new_round_is_refused_and_walked_out(&db);
}

/// The state is put back as it was after the first run and before its load, and the load removed that run's files: the load does not take the table for its own, and with the table dropped as it asks it refuses to load the later rows alone. Fix cell of #2131.
fn an_older_state_put_back_stops_the_load(served: Option<Served>) {
    let Some(mut s) = served else { return };
    s.export_rig_mut().rebuilt(|r| r.on_state(String::new()));
    s.export_a_round();
    let state = s
        .export_rig()
        .config_path()
        .with_file_name(".rivet_state.db");
    let copy = state.with_file_name("older_copy.db");
    rusqlite::Connection::open(&state)
        .and_then(|con| con.execute("VACUUM INTO ?1", [copy.to_string_lossy()]))
        .expect("copy the state");
    s.w.load(s.export_rig());
    let db = s.w.database().to_string();
    assert_eq!(s.served_by(&db), s.source_keys(), "the first round");
    for name in [".rivet_state.db-wal", ".rivet_state.db-shm"] {
        let _ = std::fs::remove_file(state.with_file_name(name));
    }
    std::fs::copy(&copy, &state).expect("put the copy back");

    s.export_a_round();
    let out = s.export_rig().load_args_env(&[], &s.w.load_envs());
    assert_refused(&out, NOT_RIVETS);
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(said.contains("put back from an older copy"), "{said}");
    for verb in ["DROP", "CREATE"] {
        clickhouse_run_sql_json(&format!("{verb} DATABASE {db}"));
    }
    s.a_load_is_refused(&db);
    s.a_new_round_is_refused_and_walked_out(&db);
}

/// Two runs not loaded yet do not record where they began, as rivet 0.34 wrote them: without the first run's files the second is refused, and with them both are loaded, then the next round too.
fn unrecorded_starts_are_told_apart(served: Option<Served>) {
    let Some(mut s) = served else { return };
    s.export_a_round();
    let first: Vec<String> = s.files.borrow().keys().cloned().collect();
    s.export_a_round();
    s.forget_where_runs_began();
    let (bucket, _) = s.export_rig().fake_gcs_destination();
    for name in &first {
        assert_eq!(fake_gcs_delete_prefix(bucket, name), 1, "{name}");
    }
    let db = s.w.database().to_string();
    s.a_load_is_refused(&db);
    for name in &first {
        fake_gcs_put(bucket, name, &s.files.borrow()[name]);
    }
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&db), s.source_keys(), "both runs");
    s.export_a_round();
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&db), s.source_keys(), "the round after them");
}

/// `load.database` names another database: the loads there are refused, and with the first one put back the load delivers the source.
fn another_database_stops_the_load(served: Option<Served>) {
    let Some(mut s) = served else { return };
    let Some(other) = Warehouse::of(WarehouseKind::ClickHouse, "gonetab") else {
        return;
    };
    let home = s.w.database().to_string();
    s.two_rounds_loaded();
    s.load_into(&other);
    s.a_load_is_refused(other.database());

    s.load_home();
    s.export_a_round();
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&home), s.source_keys(), "the database put back");

    s.load_into(&other);
    s.a_new_round_is_refused_and_walked_out(other.database());
}

/// The table is there and holds no row, and the source no longer has the earlier rows: the load adds the new round and warns that the earlier rows are not in it.
fn an_emptied_table_is_loaded_with_a_warning(served: Option<Served>) {
    let Some(mut s) = served else { return };
    s.two_rounds_loaded();
    let (db, earlier) = (s.w.database().to_string(), s.last);
    clickhouse_run_sql_json(&format!("TRUNCATE TABLE {db}.{}__changes", s.landed()));
    if matches!(s.feed, Feed::Stream(_)) {
        s.delete_at_the_source(earlier);
        s.export_a_round();
    } else {
        s.export_a_round();
        s.delete_at_the_source(earlier);
    }
    let warning = "holds no rows, although earlier runs of this export delivered some";
    let said = s.w.load(s.export_rig());
    assert!(said.contains(warning), "the load warns:\n{said}");
    let newer: Vec<String> = match &s.feed {
        Feed::Resume(m, _) => m.ids(&s.table),
        Feed::Batch(..) | Feed::Stream(_) => {
            (earlier + 1..=s.last).map(|k| k.to_string()).collect()
        }
    };
    assert_eq!(i64::try_from(newer.len()), Ok(ROUND), "one round");
    assert_eq!(s.served_by(&db), newer, "the new round, and only it");
    let said = s.w.load(s.export_rig());
    assert!(!said.contains(warning), "a table with rows:\n{said}");
}

/// The change log holds what it held before the last load, as a copy put back does, and the source no longer has the rows of that load: the loads go on with a coded warning, a healthy table is never warned of, and the printed way to deliver the whole table again brings back what the source holds then.
fn an_older_copy_put_back_is_warned_of(served: Option<Served>) {
    let Some(mut s) = served else { return };
    let code = "RIVET_LOAD_TABLE_OLDER";
    let quiet = |said: &str, when: &str| assert!(!said.contains(code), "{when}:\n{said}");
    s.two_rounds_loaded();
    let db = s.w.database().to_string();
    let log = format!("{db}.{}__changes", s.landed());
    let older = s.served_by(&db).join("','");
    s.export_a_round();
    quiet(&s.w.load(s.export_rig()), "the third round");
    clickhouse_run_sql_json(&format!("OPTIMIZE TABLE {log} FINAL"));
    quiet(&s.w.load(s.export_rig()), "nothing new, merged by hand");

    clickhouse_run_sql_json(&format!(
        "ALTER TABLE {log} DELETE WHERE toString({}) NOT IN ('{older}') SETTINGS mutations_sync = 2",
        s.key_column()
    ));
    s.delete_the_last_round();
    if !matches!(s.feed, Feed::Stream(_)) {
        for _ in 0..2 {
            let said = s.w.load(s.export_rig());
            assert!(said.contains(code), "nothing new to load:\n{said}");
        }
        let ttl = format!(
            "toDate(length(assumeNotNull(toString({})))) + INTERVAL 99 YEAR",
            s.key_column()
        );
        clickhouse_run_sql_json(&format!("ALTER TABLE {log} MODIFY TTL {ttl}"));
        quiet(&s.w.load(s.export_rig()), "a table whose rows expire");
        clickhouse_run_sql_json(&format!("ALTER TABLE {log} REMOVE TTL"));
    }
    let third = s.last - ROUND + 1..=s.last;
    s.export_a_round();
    let said = s.w.load(s.export_rig());
    assert!(said.contains(code), "a new round:\n{said}");

    match &mut s.feed {
        Feed::Batch(e, _) => e.insert(&s.table, third, 10, Some(1)),
        Feed::Stream(scn) => {
            third.for_each(|id| scn.insert(id));
            scn.settle();
        }
        Feed::Resume(..) => {}
    }
    if let Feed::Stream(_) = &s.feed {
        assert!(said.contains("set a new `destination.prefix`"), "{said}");
        assert!(
            said.contains("give the export `cdc.initial: snapshot` if it has neither"),
            "{said}"
        );
        into_a_new_prefix(s.export_rig_mut());
        s.export_rig().run_ok();
        clickhouse_run_sql_json(&format!("TRUNCATE TABLE {log}"));
    } else {
        assert!(
            said.contains("run `rivet state reset -c <config>"),
            "{said}"
        );
        let r = s.export_rig();
        let out = r.cli(&["state", "reset", "--export", r.export_name()]);
        assert!(out.status.success(), "state reset: {out:?}");
        run_beside(&s.files, r, false);
    }
    quiet(&s.w.load(s.export_rig()), "the whole table again");
    s.assert_serves_the_source(&db, "the remedy's load");
    s.export_a_round();
    quiet(&s.w.load(s.export_rig()), "the round after it");
    s.assert_serves_the_source(&db, "the round after it");
    quiet(&s.w.load(s.export_rig()), "an idle load after that");
}

/// A second baseline loaded over a change log that holds only the first, a row deleted at the source in between: refused with the log untouched until the printed TRUNCATE, again after a load that dies once it appended, and then the source is served.
fn a_second_baseline_waits_for_an_emptied_log(kind: SourceType) {
    let Some(mut s) = Served::stream_export::<()>(kind) else {
        return;
    };
    let db = s.w.database().to_string();
    let log = format!("{db}.{}__changes", s.landed());
    let held = |filter: &str| -> u64 {
        clickhouse_run_sql_json(&format!(
            "SELECT toString(count()) AS n FROM {log} {filter}"
        ))[0]["n"]
            .as_str()
            .and_then(|n| n.parse().ok())
            .expect("a count")
    };
    s.export_rig().run_ok();
    s.w.load(s.export_rig());
    let first = s.source_keys();
    assert_eq!(s.served_by(&db), first, "the first baseline");
    assert_eq!(held("WHERE __op IS NOT NULL"), 0, "the log holds no change");
    let rows = held("");

    s.delete_at_the_source(1);
    s.export_rig().run_ok();
    into_a_new_prefix(s.export_rig_mut());
    s.export_rig().run_ok();
    let envs = s.w.load_envs();
    let dies = [&envs[..], &[("RIVET_TEST_PANIC_AT", "load_after_append")]].concat();
    let empty_the_log = || clickhouse_run_sql_json(&format!("TRUNCATE TABLE {log}"));
    let printed = format!("TRUNCATE TABLE `{db}`.`{}__changes`", s.landed());
    s.export_rig_mut().refuses_twice_and_walks_out(
        &["load"],
        &envs,
        REBASELINE,
        vec![
            Remedy::wrong("runs the export again", Then::Refuses(REBASELINE), |r| {
                assert_eq!(held(""), rows, "two refused loads append nothing");
                r.run_ok();
            }),
            Remedy::new(&printed, Then::DeliversTheSource, |r| {
                assert_eq!(held(""), rows, "no refused load appends");
                empty_the_log();
                let died = r.load_args_env(&[], &dies);
                assert!(!died.status.success(), "the injected panic stops the load");
                assert!(held("") > 0, "it died after its append");
                assert_refused(&r.load_args_env(&[], &envs), REBASELINE);
                empty_the_log();
            })
            .in_place(),
        ],
    );
    let source = s.source_keys();
    assert_eq!(source.len() + 1, first.len(), "one row was deleted");
    assert_eq!(
        s.served_by(&db),
        source,
        "the second baseline is the source"
    );
    s.export_a_round();
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&db), s.source_keys(), "the round after it");
}

/// `load.pk` takes one more column in by hand after an UPDATE, while the runs read by the narrower key wait: refused with no table made, until the key is put back, and the source is served then and after the next round.
fn a_hand_widened_load_key_stops_a_stream_load(kind: SourceType) {
    let Some(mut s) = Served::stream_export::<()>(kind) else {
        return;
    };
    let (db, envs) = (s.w.database().to_string(), s.w.load_envs());
    let Feed::Stream(scn) = &mut s.feed else {
        panic!("a change stream");
    };
    let id = scn.pk();
    let other = if id == "_id" { "document" } else { scn.value() };
    s.export_rig().run_ok();
    let Feed::Stream(scn) = &mut s.feed else {
        panic!("a change stream");
    };
    scn.update(1);
    scn.settle();
    s.export_rig().run_ok();
    let line = |key: &str| s.w.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), key);
    let (narrow, wide) = (line(id), line(&format!("{id}, {other}")));
    s.export_rig_mut().replace_top_line("load:", &wide);
    s.export_rig_mut().refuses_twice_and_walks_out(
        &["load"],
        &envs,
        CONFLICT,
        vec![
            Remedy::wrong("runs the export again", Then::Refuses(CONFLICT), |r| {
                assert_eq!(tables_of(&db), Vec::<String>::new(), "a refusal makes none");
                r.run_ok()
            }),
            Remedy::new(
                &format!("set `pk: [{id}]` in the export's `load:` block"),
                Then::DeliversTheSource,
                |r| {
                    r.replace_top_line("load:", &narrow);
                },
            )
            .in_place(),
        ],
    );
    assert_eq!(s.served_by(&db), s.source_keys(), "the key put back");
    s.export_a_round();
    s.w.load(s.export_rig());
    assert_eq!(s.served_by(&db), s.source_keys(), "the round after it");
}

/// The PRIMARY KEY of the source table changes after an UPDATE, first between runs that wait for one load, then after a load: refused with the warehouse as it was, until the tables are dropped and a new baseline is loaded, and the source is served then and after the next round. SQL Server and MongoDB let no captured table change its key. The oracle folds the files by the column both keys hold, because an event written before the change does not follow the new key, and grades each load by the key the source declares. Fix cell of #2106 (mysql, oracle, postgres).
fn a_changed_source_key_stops_a_stream_load(kind: SourceType) {
    a_hand_widened_load_key_stops_a_stream_load(kind);
    let Some(mut s) = Served::stream_export::<()>(kind) else {
        return;
    };
    let Feed::Stream(scn) = &s.feed else {
        panic!("a change stream");
    };
    let id = scn.pk();
    let (db, envs) = (s.w.database().to_string(), s.w.load_envs());
    let line = s.w.clickhouse_load_line(CLICKHOUSE_HTTP_URL.get(), "id");
    let line = line.replace("pk: [id]", "pk: auto");
    s.export_rig_mut().replace_top_line("load:", &line);
    s.export_rig_mut().rebuilt(|r| r.census_key(id));
    s.export_rig().run_ok();
    for (updated, key) in [(1, "id, v"), (2, "id")] {
        let Feed::Stream(scn) = &mut s.feed else {
            panic!("a change stream");
        };
        scn.update(updated);
        scn.settle();
        s.export_rig().run_ok();
        let loaded = updated > 1;
        if loaded {
            s.load_under_the_source_key(&db, id);
        }
        let Feed::Stream(scn) = &mut s.feed else {
            panic!("a change stream");
        };
        if !scn.rekey(key) {
            return;
        }
        s.export_a_round();
        let tables = tables_of(&db);
        let rows = objects_of(&db);
        assert_eq!(tables.is_empty(), !loaded, "{tables:?}");
        s.export_rig_mut().refuses_twice_and_walks_out(
            &["load"],
            &envs,
            CONFLICT,
            vec![
                Remedy::wrong("runs the export again", Then::Refuses(CONFLICT), |r| {
                    r.run_ok()
                }),
                Remedy::new(
                    "deliver the whole table again: set a new `destination.prefix` for this export",
                    Then::DeliversTheSource,
                    |r| {
                        assert_eq!(objects_of(&db), rows, "no refused load writes");
                        for verb in ["DROP", "CREATE"] {
                            clickhouse_run_sql_json(&format!("{verb} DATABASE {db}"));
                        }
                        into_a_new_prefix(r);
                        r.run_ok();
                        r.rebuilt(Rig::keyed_by_the_source);
                    },
                )
                .in_place(),
            ],
        );
        assert_eq!(s.pairs_served_by(&db), s.source_pairs(), "the new baseline");
        s.export_rig_mut().rebuilt(|r| r.census_key(id));
        s.export_a_round();
        s.load_under_the_source_key(&db, id);
    }
}

/// An incremental export whose table was dropped.
fn an_incremental_load_over_a_dropped_table(kind: SourceType) {
    a_dropped_table_stops_the_load(Served::incremental_export::<()>(kind));
}

/// A `keyset_incremental` export whose table was dropped and whose next run stopped after a page and was resumed.
fn a_keyset_incremental_load_over_a_dropped_table(kind: SourceType) {
    a_dropped_table_stops_the_load(Served::keyset_export(kind, "parallel: 1"));
}

/// A `keyset_incremental` export read by several workers whose table was dropped.
fn a_parallel_keyset_load_over_a_dropped_table(kind: SourceType) {
    a_dropped_table_stops_the_load(Served::keyset_export(kind, "parallel: 3"));
}

/// A change stream whose table was dropped.
fn a_stream_load_over_a_dropped_table(kind: SourceType) {
    a_dropped_table_stops_the_load(Served::stream_export::<()>(kind));
}

/// An incremental export whose change log was put back from an older copy.
fn an_incremental_load_over_an_older_table(kind: SourceType) {
    an_older_copy_put_back_is_warned_of(Served::incremental_export::<()>(kind));
}

/// A `keyset_incremental` export read by several workers whose change log was put back from an older copy.
fn a_parallel_keyset_load_over_an_older_table(kind: SourceType) {
    an_older_copy_put_back_is_warned_of(Served::keyset_export(kind, "parallel: 3"));
}

/// A change stream whose change log was put back from an older copy.
fn a_stream_load_over_an_older_table(kind: SourceType) {
    an_older_copy_put_back_is_warned_of(Served::stream_export::<()>(kind));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_over_an_older_table() {
    an_older_copy_put_back_is_warned_of(Served::resume_export::<()>());
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_over_a_dropped_table() {
    a_dropped_table_stops_the_load(Served::resume_export::<()>());
}

/// An incremental export whose state was put back from an older copy.
fn an_incremental_load_after_an_older_state(kind: SourceType) {
    an_older_state_put_back_stops_the_load(Served::incremental_export::<()>(kind));
}

/// A `keyset_incremental` export whose state was put back from an older copy, then ones whose runs do not record where they began. Fix cell of #2218.
fn a_keyset_incremental_load_after_an_older_state(kind: SourceType) {
    an_older_state_put_back_stops_the_load(Served::keyset_export(kind, "parallel: 1"));
    for workers in ["parallel: 1", "parallel: 3"] {
        unrecorded_starts_are_told_apart(Served::keyset_export(kind, workers));
    }
}

/// A MongoDB `resume: true` export after an older state, then one whose runs do not record where they began. Fix cell of #2218.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_after_an_older_state() {
    an_older_state_put_back_stops_the_load(Served::resume_export::<()>());
    unrecorded_starts_are_told_apart(Served::resume_export::<()>());
}

/// An incremental export loaded into another database.
fn an_incremental_load_into_another_database(kind: SourceType) {
    another_database_stops_the_load(Served::incremental_export::<()>(kind));
}

/// A change stream loaded into another database.
fn a_stream_load_into_another_database(kind: SourceType) {
    another_database_stops_the_load(Served::stream_export::<()>(kind));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_into_another_database() {
    another_database_stops_the_load(Served::resume_export::<()>());
}

/// An incremental export whose table was emptied.
fn an_incremental_load_over_an_emptied_table(kind: SourceType) {
    an_emptied_table_is_loaded_with_a_warning(Served::incremental_export::<()>(kind));
}

/// A change stream whose table was emptied.
fn a_stream_load_over_an_emptied_table(kind: SourceType) {
    an_emptied_table_is_loaded_with_a_warning(Served::stream_export::<()>(kind));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_resume_load_over_an_emptied_table() {
    an_emptied_table_is_loaded_with_a_warning(Served::resume_export::<()>());
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_a_dropped_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_over_a_dropped_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_a_dropped_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_over_a_dropped_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_a_dropped_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_over_a_dropped_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_a_dropped_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_over_a_dropped_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_after_an_older_state_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_after_an_older_state(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_after_an_older_state_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_after_an_older_state(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_after_an_older_state_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_after_an_older_state(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_after_an_older_state_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_after_an_older_state(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_after_an_older_state_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_incremental_load_after_an_older_state(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_after_an_older_state_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_incremental_load_after_an_older_state(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_after_an_older_state_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_incremental_load_after_an_older_state(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_after_an_older_state_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_incremental_load_after_an_older_state(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_over_a_dropped_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_incremental_load_over_a_dropped_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_over_a_dropped_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_incremental_load_over_a_dropped_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_over_a_dropped_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_incremental_load_over_a_dropped_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_keyset_incremental_load_over_a_dropped_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_incremental_load_over_a_dropped_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_parallel_keyset_load_over_a_dropped_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_parallel_keyset_load_over_a_dropped_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_parallel_keyset_load_over_a_dropped_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_parallel_keyset_load_over_a_dropped_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_parallel_keyset_load_over_a_dropped_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_parallel_keyset_load_over_a_dropped_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_parallel_keyset_load_over_a_dropped_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_parallel_keyset_load_over_a_dropped_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_a_dropped_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_load_over_a_dropped_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_a_dropped_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_load_over_a_dropped_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_a_dropped_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_load_over_a_dropped_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_a_dropped_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_load_over_a_dropped_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_a_dropped_table_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_load_over_a_dropped_table(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_another_database_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_into_another_database(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_another_database_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_into_another_database(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_another_database_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_into_another_database(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_into_another_database_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_into_another_database(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_another_database_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_load_into_another_database(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_another_database_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_load_into_another_database(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_another_database_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_load_into_another_database(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_another_database_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_load_into_another_database(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_into_another_database_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_load_into_another_database(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_emptied_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_over_an_emptied_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_emptied_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_over_an_emptied_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_emptied_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_over_an_emptied_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_emptied_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_over_an_emptied_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_emptied_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_load_over_an_emptied_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_emptied_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_load_over_an_emptied_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_emptied_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_load_over_an_emptied_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_emptied_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_load_over_an_emptied_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_emptied_table_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_load_over_an_emptied_table(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_older_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_incremental_load_over_an_older_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_older_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_incremental_load_over_an_older_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_older_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_incremental_load_over_an_older_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_load_over_an_older_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_incremental_load_over_an_older_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_parallel_keyset_load_over_an_older_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_parallel_keyset_load_over_an_older_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_parallel_keyset_load_over_an_older_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_parallel_keyset_load_over_an_older_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_parallel_keyset_load_over_an_older_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_parallel_keyset_load_over_an_older_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_parallel_keyset_load_over_an_older_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_parallel_keyset_load_over_an_older_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_older_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_load_over_an_older_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_older_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_load_over_an_older_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_older_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_load_over_an_older_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_older_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_load_over_an_older_table(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_load_over_an_older_table_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_load_over_an_older_table(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_baseline_waits_for_an_emptied_log_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_second_baseline_waits_for_an_emptied_log(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_baseline_waits_for_an_emptied_log_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_second_baseline_waits_for_an_emptied_log(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_baseline_waits_for_an_emptied_log_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_second_baseline_waits_for_an_emptied_log(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_baseline_waits_for_an_emptied_log_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_second_baseline_waits_for_an_emptied_log(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_second_baseline_waits_for_an_emptied_log_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_second_baseline_waits_for_an_emptied_log(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_source_key_stops_a_stream_load_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_changed_source_key_stops_a_stream_load(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_source_key_stops_a_stream_load_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_changed_source_key_stops_a_stream_load(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_source_key_stops_a_stream_load_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_changed_source_key_stops_a_stream_load(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_source_key_stops_a_stream_load_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_changed_source_key_stops_a_stream_load(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_changed_source_key_stops_a_stream_load_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_changed_source_key_stops_a_stream_load(SourceType::Mongo)
}

// @generated end

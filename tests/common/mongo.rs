//! MongoDB live-test helper — driver-backed fixture seeding + verification for
//! `tests/live/live_mongo.rs` and `live_cdc_mongo.rs`.
//!
//! Connects with `directConnection=true`: the port-mapped single-node replica
//! set advertises its in-container host, which a host client cannot re-resolve
//! (a `ReplicaSetNoPrimary` otherwise). One owned tokio runtime bridges the async
//! driver to the sync test body, mirroring `common::mssql`'s tiberius helper.
#![allow(dead_code)]

use std::collections::BTreeMap;

use futures_util::TryStreamExt;
use mongodb::bson::{Bson, Document, doc};
use mongodb::{Client, Collection};
use rivet::config::SourceType;

pub struct MongoTest {
    rt: tokio::runtime::Runtime,
    client: Client,
    db: String,
}

impl MongoTest {
    /// Connect to a Mongo on `port` (`27017` standalone, `27018` replica set).
    pub fn connect(port: u16, db: &str) -> Self {
        crate::common::drove(SourceType::Mongo);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let uri = format!("mongodb://127.0.0.1:{port}/{db}?directConnection=true");
        let client =
            rt.block_on(async { Client::with_uri_str(&uri).await.expect("mongo: connect") });
        Self {
            rt,
            client,
            db: db.to_string(),
        }
    }

    /// Connect through a full `url` (credentials included) to `db`.
    pub fn connect_url(url: &str, db: &str) -> Self {
        crate::common::drove(SourceType::Mongo);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let client =
            rt.block_on(async { Client::with_uri_str(url).await.expect("mongo: connect") });
        Self {
            rt,
            client,
            db: db.to_string(),
        }
    }

    /// Run `command` against `db` and return the server's reply or its error text.
    pub fn run_command_on(&self, db: &str, command: Document) -> Result<Document, String> {
        self.rt.block_on(async {
            self.client
                .database(db)
                .run_command(command)
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// A transaction that has changed the document `id` of `name` and stays open until [`MongoTest::abort`].
    pub fn open_transaction(&self, name: &str, id: i64) -> mongodb::ClientSession {
        self.rt.block_on(async {
            let mut session = self.client.start_session().await.expect("a session");
            session.start_transaction().await.expect("a transaction");
            let change = doc! { "$set": { "v": "held" } };
            let coll = self.coll(name);
            let changed = coll
                .update_one(doc! { "_id": id }, change)
                .session(&mut session)
                .await;
            assert_eq!(changed.expect("mongo: update").modified_count, 1);
            session
        })
    }

    /// End the transaction of `session` without its changes.
    pub fn abort(&self, mut session: mongodb::ClientSession) {
        let ended = self
            .rt
            .block_on(async { session.abort_transaction().await });
        ended.expect("mongo: abort");
    }

    /// Store `doc` in `name` with every `ZZ` of its bytes made two bytes no UTF-8 text holds.
    pub fn store_broken(&self, name: &str, doc: Document) {
        let command = doc! { "insert": name, "documents": [doc] };
        let mut bytes = mongodb::bson::to_vec(&command).expect("mongo: the command's bytes");
        for at in 1..bytes.len() {
            if bytes[at - 1..=at] == *b"ZZ" {
                bytes[at - 1..=at].copy_from_slice(b"\xc3\x28");
            }
        }
        let command = mongodb::bson::RawDocumentBuf::from_bytes(bytes).expect("mongo: a command");
        self.rt.block_on(async {
            self.client
                .database(&self.db)
                .run_raw_command(command)
                .await
                .expect("mongo: store a broken text");
        });
    }

    /// The database this helper works in.
    pub fn name(&self) -> &str {
        &self.db
    }

    /// Test-URL for the rivet binary (matches the connection this helper uses).
    pub fn url(port: u16, db: &str) -> String {
        crate::common::drove(SourceType::Mongo);
        format!("mongodb://127.0.0.1:{port}/{db}?directConnection=true")
    }

    /// Full server version via `buildInfo` (`4.4.30`); empty if unavailable.
    pub fn server_version(&self) -> String {
        self.rt.block_on(async {
            self.client
                .database("admin")
                .run_command(doc! { "buildInfo": 1 })
                .await
                .ok()
                .and_then(|d| d.get_str("version").ok().map(str::to_string))
                .unwrap_or_default()
        })
    }

    /// Whether the server is a mongos (`hello.msg == "isdbgrid"`).
    pub fn is_mongos(&self) -> bool {
        self.rt.block_on(async {
            self.client
                .database("admin")
                .run_command(doc! { "hello": 1 })
                .await
                .ok()
                .and_then(|d| d.get_str("msg").ok().map(|m| m == "isdbgrid"))
                .unwrap_or(false)
        })
    }

    /// Server major version via `buildInfo` (4, 5, 6, 7, 8); `0` if unavailable.
    /// Used to skip version-gated tests — e.g. `read_concern: snapshot` needs 5.0+,
    /// so on 4.4 the snapshot test self-skips rather than failing the matrix.
    pub fn server_major(&self) -> u32 {
        self.rt.block_on(async {
            self.client
                .database("admin")
                .run_command(doc! { "buildInfo": 1 })
                .await
                .ok()
                .and_then(|d| d.get_str("version").ok().map(str::to_string))
                .and_then(|v| v.split('.').next().and_then(|s| s.parse().ok()))
                .unwrap_or(0)
        })
    }

    /// Turn on `changeStreamPreAndPostImages` for one collection (6.0+).
    ///
    /// Off by DEFAULT and per-COLLECTION, which is why it needs saying in a test
    /// rather than in the stack: rivet asks for
    /// `full_document_before_change(WhenAvailable)`, so on a default collection a
    /// delete's `document` is legitimately NULL and the request is a silent no-op.
    /// Whether the pre-image actually arrives when the collection HAS it enabled is
    /// a different question, and it is the one nothing asked.
    ///
    /// Returns false when the server is too old to honour it, so a caller on 4.4/5.0
    /// can say "not applicable here" out loud instead of asserting a null.
    pub fn enable_pre_images(&self, name: &str) -> bool {
        if self.server_major() < 6 {
            return false;
        }
        self.rt.block_on(async {
            self.client
                .database(&self.db)
                .run_command(doc! {
                    "collMod": name,
                    "changeStreamPreAndPostImages": { "enabled": true },
                })
                .await
                .is_ok()
        })
    }

    fn coll(&self, name: &str) -> Collection<Document> {
        self.client.database(&self.db).collection(name)
    }

    pub fn drop_collection(&self, name: &str) {
        self.rt.block_on(async {
            let _ = self.coll(name).drop().await;
        });
    }

    /// A fresh, EMPTY collection: dropped, then created explicitly. Mongo creates a
    /// collection on first write, so "empty" and "absent" differ — and rivet refuses
    /// a batch export of an absent one.
    pub fn create_empty_collection(&self, name: &str) {
        self.drop_collection(name);
        self.rt.block_on(async {
            self.client
                .database(&self.db)
                .create_collection(name)
                .await
                .expect("mongo: create_collection");
        });
    }

    /// Create the view `name` that reads the whole collection `base`.
    pub fn create_view(&self, name: &str, base: &str) {
        let view = doc! { "create": name, "viewOn": base, "pipeline": [] };
        self.run_command_on(&self.db, view)
            .expect("mongo: create the view");
    }

    /// Create the time series collection `name` over the time field `field`.
    pub fn create_time_series(&self, name: &str, field: &str) {
        let series = doc! { "create": name, "timeseries": { "timeField": field } };
        self.run_command_on(&self.db, series)
            .expect("mongo: create the time series collection");
    }

    /// Rename the collection `from` to `to`.
    pub fn rename_collection(&self, from: &str, to: &str) {
        let (from, to) = (format!("{}.{from}", self.db), format!("{}.{to}", self.db));
        self.run_command_on("admin", doc! { "renameCollection": from, "to": to })
            .expect("mongo: rename the collection");
    }

    /// Drop the whole test database this helper is connected to.
    pub fn drop_database(&self) {
        self.rt.block_on(async {
            let _ = self.client.database(&self.db).drop().await;
        });
    }
}

/// Drops a per-test MongoDB database when it goes out of scope — a scenario that
/// names a fresh `unique_name` database per run must not leave one behind per run.
pub struct MongoDbGuard {
    pub port: u16,
    pub db: String,
}

impl Drop for MongoDbGuard {
    fn drop(&mut self) {
        MongoTest::connect(self.port, &self.db).drop_database();
    }
}

impl MongoTest {
    pub fn insert_many(&self, name: &str, docs: Vec<Document>) {
        self.rt.block_on(async {
            self.coll(name)
                .insert_many(docs)
                .await
                .expect("mongo: insert_many");
        });
    }

    /// Adds the document `id` with `n`, its place, as text; the server keeps none for an `_id` it does not take.
    pub fn put(&self, name: &str, id: Bson, n: usize) {
        let documents = [doc! { "_id": id, "n": n.to_string() }];
        let command = doc! { "insert": name, "documents": &documents[..] };
        self.run_command_on(&self.db, command)
            .expect("mongo: an insert the server answers");
    }

    /// The text `field` of every document of `name`, in the order the server sorts `_id`.
    pub fn sorted_by_id(&self, name: &str, field: &str) -> Vec<String> {
        self.rt.block_on(async {
            let coll = self.coll(name);
            let sorted = coll.find(doc! {}).sort(doc! { "_id": 1 });
            let docs: Vec<Document> = sorted
                .await
                .expect("mongo: find")
                .try_collect()
                .await
                .expect("mongo: read");
            docs.iter()
                .map(|d| d.get_str(field).expect("a text field").to_string())
                .collect()
        })
    }

    /// Fresh collection of `n` docs `{_id: 1..=n, v: "row<i>"}` (integer `_id`).
    pub fn seed_int_id(&self, name: &str, n: i64) {
        self.drop_collection(name);
        let docs = (1..=n)
            .map(|i| doc! { "_id": i, "v": format!("row{i}") })
            .collect();
        self.insert_many(name, docs);
    }

    /// Fresh collection of `n` docs `{_id: first..first+n, v: "row<i>"}` (integer `_id`).
    pub fn seed_int_id_from(&self, name: &str, first: i64, n: i64) {
        self.drop_collection(name);
        let docs = (first..first + n)
            .map(|i| doc! { "_id": i, "v": format!("row{i}") })
            .collect();
        self.insert_many(name, docs);
    }

    /// Append `n` docs `{_id: first..first+n, v: "row<i>"}` (integer `_id`) to `name`, keeping what it holds.
    pub fn append_int_id(&self, name: &str, first: i64, n: i64) {
        let docs = (first..first + n)
            .map(|i| doc! { "_id": i, "v": format!("row{i}") })
            .collect();
        self.insert_many(name, docs);
    }

    /// Append one doc `{_id: id, v}` to `name`, its `_id` of any BSON type.
    pub fn append_one(&self, name: &str, id: impl Into<Bson>, v: &str) {
        self.insert_many(name, vec![doc! { "_id": id.into(), "v": v }]);
    }

    /// Fresh collection of `n` docs with string `_id` `sku-00001`…
    pub fn seed_string_id(&self, name: &str, n: i64) {
        self.drop_collection(name);
        let docs = (1..=n)
            .map(|i| doc! { "_id": format!("sku-{i:05}"), "v": i })
            .collect();
        self.insert_many(name, docs);
    }

    /// Fresh collection of `n` docs with auto ObjectId `_id`.
    pub fn seed_objectid(&self, name: &str, n: i64) {
        self.drop_collection(name);
        let docs = (0..n)
            .map(|i| doc! { "seq": i, "v": format!("v{i}") })
            .collect();
        self.insert_many(name, docs);
    }

    /// Append `n` docs with fresh (ascending) ObjectId `_id`s.
    pub fn append_objectid(&self, name: &str, n: i64) {
        let docs = (0..n)
            .map(|i| doc! { "seq": i, "v": format!("v{i}") })
            .collect();
        self.insert_many(name, docs);
    }

    /// Every `_id` of `name` as rivet's `_id` column renders it (ObjectId as hex), sorted.
    pub fn ids(&self, name: &str) -> Vec<String> {
        self.rt.block_on(async {
            let mut cur = self.coll(name).find(doc! {}).await.expect("mongo: find");
            let mut out = Vec::new();
            while let Some(d) = cur.try_next().await.expect("mongo: cursor") {
                out.push(match d.get("_id") {
                    Some(Bson::ObjectId(o)) => o.to_hex(),
                    Some(other) => other.to_string(),
                    None => continue,
                });
            }
            out.sort();
            out
        })
    }

    pub fn upsert_set(&self, name: &str, id: i64, field: &str, val: &str) {
        self.rt.block_on(async {
            self.coll(name)
                .update_one(doc! { "_id": id }, doc! { "$set": { field: val } })
                .upsert(true)
                .await
                .expect("mongo: upsert");
        });
    }

    /// `$set` `fields` on the document `id`, upserting it.
    pub fn upsert_fields(&self, name: &str, id: i64, fields: Document) {
        self.rt.block_on(async {
            self.coll(name)
                .update_one(doc! { "_id": id }, doc! { "$set": fields })
                .upsert(true)
                .await
                .expect("mongo: upsert");
        });
    }

    /// `$unset` `field` on the document `id`.
    pub fn unset_field(&self, name: &str, id: i64, field: &str) {
        self.rt.block_on(async {
            self.coll(name)
                .update_one(doc! { "_id": id }, doc! { "$unset": { field: "" } })
                .await
                .expect("mongo: unset");
        });
    }

    pub fn delete_one(&self, name: &str, id: i64) {
        self.rt.block_on(async {
            self.coll(name)
                .delete_one(doc! { "_id": id })
                .await
                .expect("mongo: delete_one");
        });
    }

    /// Delete the one document whose `_id` is exactly `id` (any BSON type).
    pub fn delete_bson_id(&self, name: &str, id: Bson) {
        self.rt.block_on(async {
            self.coll(name)
                .delete_one(doc! { "_id": id })
                .await
                .expect("mongo: delete_one");
        });
    }

    /// Replace the one document `id` equals with `doc`, whose `_id` may be the same value of another BSON type.
    pub fn replace_bson_id(&self, name: &str, id: Bson, doc: Document) {
        self.rt.block_on(async {
            let done = self.coll(name).replace_one(doc! { "_id": id }, doc).await;
            let done = done.expect("mongo: replace_one");
            assert_eq!(done.matched_count, 1, "one document is replaced");
        });
    }

    /// `(id, field, value)` upserts of `ops`, in order, in a transaction that is left open.
    fn open_updates(&self, name: &str, ops: &[(i64, &str, &str)]) -> mongodb::ClientSession {
        self.rt.block_on(async {
            let mut s = self
                .client
                .start_session()
                .await
                .expect("mongo: start_session");
            s.start_transaction()
                .await
                .expect("mongo: start_transaction");
            let c = self.coll(name);
            for (id, field, val) in ops {
                c.update_one(doc! { "_id": id }, doc! { "$set": { *field: *val } })
                    .upsert(true)
                    .session(&mut s)
                    .await
                    .expect("mongo: txn update");
            }
            s
        })
    }

    /// Commit what [`Self::open_updates`] left open.
    fn commit(&self, mut session: mongodb::ClientSession) {
        self.rt
            .block_on(async { session.commit_transaction().await })
            .expect("mongo: commit");
    }

    /// Apply `(id, field, value)` ops inside ONE transaction — the same `_id` touched twice is exactly the intra-transaction CDC-ordering case.
    pub fn txn_updates(&self, name: &str, ops: &[(i64, &str, &str)]) {
        self.commit(self.open_updates(name, ops));
    }

    /// The document `id` upserted with `v` in a transaction that stays open until the answer is called.
    pub fn open_insert(self, name: &str, id: i64) -> Box<dyn FnOnce()> {
        let session = self.open_updates(name, &[(id, "v", &id.to_string())]);
        Box::new(move || self.commit(session))
    }

    /// `ops` upserts then a delete of `delete_id`, all inside ONE transaction.
    pub fn txn_updates_then_delete(&self, name: &str, ops: &[(i64, &str, &str)], delete_id: i64) {
        self.rt.block_on(async {
            let mut s = self
                .client
                .start_session()
                .await
                .expect("mongo: start_session");
            s.start_transaction()
                .await
                .expect("mongo: start_transaction");
            let c = self.coll(name);
            for (id, field, val) in ops {
                c.update_one(doc! { "_id": id }, doc! { "$set": { *field: *val } })
                    .upsert(true)
                    .session(&mut s)
                    .await
                    .expect("mongo: txn update");
            }
            c.delete_one(doc! { "_id": delete_id })
                .session(&mut s)
                .await
                .expect("mongo: txn delete");
            s.commit_transaction().await.expect("mongo: commit");
        });
    }

    /// `(collection, id, field, value)` upserts applied inside ONE transaction, in order.
    pub fn txn_updates_across(&self, ops: &[(&str, i64, &str, &str)]) {
        self.rt.block_on(async {
            let mut s = self
                .client
                .start_session()
                .await
                .expect("mongo: start_session");
            s.start_transaction()
                .await
                .expect("mongo: start_transaction");
            for (name, id, field, val) in ops {
                self.coll(name)
                    .update_one(doc! { "_id": id }, doc! { "$set": { *field: *val } })
                    .upsert(true)
                    .session(&mut s)
                    .await
                    .expect("mongo: txn update");
            }
            s.commit_transaction().await.expect("mongo: commit");
        });
    }

    /// One transaction upserting into TWO collections — the boundary ends on the
    /// second (the "uncaptured" one). Exercises a CDC config that routes only the
    /// first collection while a transaction spans both.
    pub fn txn_two_collections(&self, a: &str, a_id: i64, b: &str, b_id: i64) {
        self.rt.block_on(async {
            let mut s = self
                .client
                .start_session()
                .await
                .expect("mongo: start_session");
            s.start_transaction()
                .await
                .expect("mongo: start_transaction");
            self.coll(a)
                .update_one(doc! { "_id": a_id }, doc! { "$set": { "v": "in_txn" } })
                .upsert(true)
                .session(&mut s)
                .await
                .expect("mongo: txn coll a");
            self.coll(b)
                .update_one(doc! { "_id": b_id }, doc! { "$set": { "v": "in_txn" } })
                .upsert(true)
                .session(&mut s)
                .await
                .expect("mongo: txn coll b");
            s.commit_transaction().await.expect("mongo: commit");
        });
    }

    pub fn count(&self, name: &str) -> u64 {
        self.rt.block_on(async {
            self.coll(name)
                .count_documents(doc! {})
                .await
                .expect("mongo: count")
        })
    }

    /// How many documents actually CARRY `field` — MongoDB's own answer, for a
    /// per-field presence profile against a captured CDC change log. `$exists`
    /// rather than a non-null test: the question is whether the key is there at
    /// all, which is exactly what a renderer that drops a field would change.
    pub fn count_field_present(&self, name: &str, field: &str) -> u64 {
        self.rt.block_on(async {
            self.coll(name)
                .count_documents(doc! { field: { "$exists": true } })
                .await
                .expect("mongo: count field present")
        })
    }

    /// Current `_id → field` state (integer `_id`) — the oracle a dedup of the
    /// captured CDC change log must reproduce exactly.
    pub fn current_state_i64(&self, name: &str, field: &str) -> BTreeMap<i64, String> {
        self.rt.block_on(async {
            let mut cur = self.coll(name).find(doc! {}).await.expect("mongo: find");
            let mut out = BTreeMap::new();
            while let Some(d) = cur.try_next().await.expect("mongo: cursor") {
                let id = match d.get("_id") {
                    Some(Bson::Int64(i)) => *i,
                    Some(Bson::Int32(i)) => i64::from(*i),
                    _ => continue,
                };
                let v = match d.get(field) {
                    Some(Bson::String(s)) => s.clone(),
                    Some(other) => other.to_string(),
                    None => continue,
                };
                out.insert(id, v);
            }
            out
        })
    }
}

impl MongoTest {
    /// The string `field` of every document of `name`, sorted: the source side of a typed-`_id` read-back.
    pub fn string_values(&self, name: &str, field: &str) -> Vec<String> {
        self.rt.block_on(async {
            let mut cur = self.coll(name).find(doc! {}).await.expect("mongo: find");
            let mut out = Vec::new();
            while let Some(d) = cur.try_next().await.expect("mongo: cursor") {
                if let Some(Bson::String(s)) = d.get(field) {
                    out.push(s.clone());
                }
            }
            out.sort();
            out
        })
    }
}

impl MongoTest {
    /// Append `ids` as `{_id, v, pad}` documents — the soak stand's seed, matching
    /// the SQL engines' `(id, v, pad)` shape so one census and one read-back oracle
    /// serve every engine.
    ///
    /// APPENDS rather than recreating: a soak cycles, and `seed_int_id` drops the
    /// collection first, which would make each cycle's census compare against a
    /// source that no longer holds the earlier cycles.
    ///
    /// Batched, because a million single inserts measure the driver's round trips.
    /// Each insert is still its OWN commit here — Mongo has no multi-document
    /// transaction in this path, which is exactly the property the soak checks.
    pub fn append_padded(&self, name: &str, ids: std::ops::RangeInclusive<usize>, pad: usize) {
        let padding = "x".repeat(pad);
        let document = |i| {
            let i = i64::try_from(i).unwrap();
            doc! { "_id": i, "v": i, "pad": padding.clone() }
        };
        self.append_documents(name, ids.map(document));
    }

    /// Insert `docs`, a thousand a request, keeping what the collection holds.
    pub fn append_documents(&self, name: &str, docs: impl Iterator<Item = Document>) {
        let mut docs = docs.peekable();
        while docs.peek().is_some() {
            self.insert_many(name, docs.by_ref().take(1000).collect());
        }
    }
}

impl MongoTest {
    /// How many cursors nobody reads the server holds open over this database.
    pub fn idle_cursors(&self) -> usize {
        self.rt.block_on(async {
            let mut ops = self
                .client
                .database("admin")
                .aggregate([
                    doc! { "$currentOp": { "allUsers": true, "idleCursors": true } },
                    doc! { "$match": { "type": "idleCursor", "ns": { "$regex": format!("^{}\\.", self.db) } } },
                ])
                .await
                .expect("mongo: $currentOp");
            let mut open = 0;
            while ops.try_next().await.expect("mongo: $currentOp cursor").is_some() {
                open += 1;
            }
            open
        })
    }

    /// Kill on the server the cursors and operations other clients hold on collection `name`, polling up to 60 s for one; how many were killed.
    pub fn kill_readers(&self, name: &str) -> usize {
        let ns = format!("{}.{name}", self.db);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        self.rt.block_on(async {
            let (admin, db) = (
                self.client.database("admin"),
                self.client.database(&self.db),
            );
            let mut killed = 0;
            while killed == 0 && std::time::Instant::now() < deadline {
                let mut ops = admin
                    .aggregate([
                        doc! { "$currentOp": { "allUsers": true, "idleCursors": true } },
                        doc! { "$match": { "ns": &ns } },
                    ])
                    .await
                    .expect("mongo: $currentOp");
                while let Some(op) = ops.try_next().await.expect("mongo: $currentOp cursor") {
                    let kill = match op.get_document("cursor").map(|c| c.get("cursorId")) {
                        Ok(Some(id)) => {
                            db.run_command(doc! { "killCursors": name, "cursors": [id.clone()] })
                        }
                        _ => match op.get("opid") {
                            Some(opid) => {
                                admin.run_command(doc! { "killOp": 1, "op": opid.clone() })
                            }
                            None => continue,
                        },
                    };
                    killed += usize::from(kill.await.is_ok());
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            killed
        })
    }
}

/// Shard names of the `shard` profile in docker-compose.yaml.
pub const SHARDS: [&str; 2] = ["sharda", "shardb"];

impl MongoTest {
    /// Shard `name` on `_id` (ranged), cut at `splits`, and spread the chunks over both shards by turns.
    pub fn shard_collection(&self, name: &str, splits: &[i64]) {
        let ns = format!("{}.{name}", self.db);
        self.rt.block_on(async {
            let admin = self.client.database("admin");
            let _ = self.coll(name).drop().await;
            admin
                .run_command(doc! { "enableSharding": &self.db })
                .await
                .expect("mongo: enableSharding");
            admin
                .run_command(doc! { "shardCollection": &ns, "key": { "_id": 1 } })
                .await
                .expect("mongo: shardCollection");
            for at in splits {
                admin
                    .run_command(doc! { "split": &ns, "middle": { "_id": *at } })
                    .await
                    .expect("mongo: split");
            }
        });
        for (i, at) in std::iter::once(&i64::MIN).chain(splits).enumerate() {
            let probe = if *at == i64::MIN { splits[0] - 1 } else { *at };
            self.move_chunk(name, probe, SHARDS[i % 2]);
        }
    }

    /// Move the chunk holding `_id` to shard `to` without waiting for the orphan delete; whether the server accepted it.
    pub fn move_chunk(&self, name: &str, id: i64, to: &str) -> bool {
        let ns = format!("{}.{name}", self.db);
        self.rt.block_on(async {
            self.client
                .database("admin")
                .run_command(doc! {
                    "moveChunk": &ns,
                    "find": { "_id": id },
                    "to": to,
                    "_waitForDelete": false,
                    "maxTimeMS": 20000,
                })
                .await
                .is_ok()
        })
    }
}

/// Writes a no-op into the log of the replica set every 100 ms until dropped: a server others use, over which a stream need not wait for the server's own no-op.
pub struct BusyServer(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl BusyServer {
    /// Start writing on the server at `port`.
    pub fn start(port: u16) -> Self {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = stop.clone();
        std::thread::spawn(move || {
            let m = MongoTest::connect(port, "admin");
            while !flag.load(std::sync::atomic::Ordering::Relaxed) {
                let note = doc! { "appendOplogNote": 1, "data": { "rivet": "busy" } };
                m.run_command_on("admin", note).expect("a no-op in the log");
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        });
        Self(stop)
    }
}

impl Drop for BusyServer {
    /// Stop writing.
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Moves chunks of `db.coll` back and forth between the shards on its own connection until stopped.
pub struct ChunkMover {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handle: Option<std::thread::JoinHandle<(u32, u32)>>,
}

impl ChunkMover {
    pub fn start(port: u16, db: &str, coll: &str, ids: Vec<i64>) -> Self {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = stop.clone();
        let (db, coll) = (db.to_string(), coll.to_string());
        let handle = std::thread::spawn(move || {
            let m = MongoTest::connect(port, &db);
            let (mut moved, mut refused) = (0u32, 0u32);
            let mut turn = 0usize;
            while !flag.load(std::sync::atomic::Ordering::Relaxed) {
                let id = ids[turn % ids.len()];
                let to = SHARDS[(turn / ids.len() + turn) % 2];
                if m.move_chunk(&coll, id, to) {
                    moved += 1;
                } else {
                    refused += 1;
                }
                turn += 1;
                std::thread::sleep(std::time::Duration::from_millis(200));
            }
            (moved, refused)
        });
        Self {
            stop,
            handle: Some(handle),
        }
    }

    /// Stop the mover; `(moves accepted, moves refused)`.
    pub fn stop(mut self) -> (u32, u32) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        self.handle.take().unwrap().join().expect("chunk mover")
    }
}

/// Number of documents the sharded cells seed: `_id` 1..=SHARD_DOCS, cut at a third and two thirds.
pub const SHARD_DOCS: i64 = 60;
pub const SHARD_SPLITS: [i64; 2] = [21, 41];

impl MongoTest {
    /// One round of the sharded workload: single-shard upserts, a transaction over all three ranges that touches one key twice, and a delete; every value is a distinct integer.
    pub fn shard_round(&self, name: &str, round: i64) {
        for k in 0..6 {
            let id = (round * 7 + k * 11) % SHARD_DOCS + 1;
            self.upsert_set(name, id, "v", &(round * 100 + k).to_string());
        }
        let (a, b, c) = (round % 20 + 1, round % 20 + 21, round % 20 + 41);
        let tag = |t: i64| (round * 100 + 10 + t).to_string();
        let (t1, t2, t3, t4) = (tag(1), tag(2), tag(3), tag(4));
        self.txn_updates(
            name,
            &[(a, "v", &t1), (b, "v", &t2), (c, "v", &t3), (b, "v", &t4)],
        );
        self.delete_one(name, (round * 13) % SHARD_DOCS + 1);
    }
}

/// A document with a value of every BSON type, the numbers at their edges.
pub fn document_of_every_bson_type(id: i64) -> Document {
    use mongodb::bson::spec::BinarySubtype;
    use mongodb::bson::{
        Binary, DateTime, JavaScriptCodeWithScope, Regex, Timestamp, oid::ObjectId,
    };
    let decimals = ["1E+3", "0.10", "-1.5E-6143", "NaN", "Infinity"];
    let decimals = decimals.map(|d| Bson::Decimal128(d.parse().expect("a Decimal128")));
    let dates = [-62_135_596_800_000, -1, 0, 1_709_209_815_123, i64::MAX];
    doc! {
        "_id": id,
        "oid": ObjectId::new(),
        "flag": true,
        "doubles": [0.1 + 0.2, -0.0, 5.0, 1e300, 5e-324, -4.524_553_524_882_604e-32],
        "specials": [f64::NAN, f64::INFINITY, f64::NEG_INFINITY],
        "ints": [i32::MIN, 0, i32::MAX],
        "longs": [i64::MIN, 0_i64, 9_007_199_254_740_993_i64, i64::MAX],
        "decimals": decimals.to_vec(),
        "dates": dates.map(DateTime::from_millis).to_vec(),
        "texts": ["", "a\"\\\u{0}\u{1F600}\u{2028}", "$date"],
        "others": [Bson::Null, Bson::Undefined, Bson::MinKey, Bson::MaxKey],
        "raw": Binary { subtype: BinarySubtype::Uuid, bytes: vec![9; 16] },
        "regex": Regex { pattern: "a/b".into(), options: "xi".into() },
        "code": Bson::JavaScriptCode("f()".into()),
        "scoped": JavaScriptCodeWithScope { code: "g()".into(), scope: doc! { "n": 5_i64 } },
        "symbol": Bson::Symbol("s".into()),
        "at": Timestamp { time: u32::MAX, increment: 1 },
        "nested": { "deep": [{ "n": 1_i64 }, []] },
        "ref": { "$ref": "users", "$id": 5_i64 },
    }
}

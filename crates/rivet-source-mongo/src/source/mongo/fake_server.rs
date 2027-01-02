//! A scripted in-process MongoDB server: the offline stand for the reads that name a collection by its listing.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};

use mongodb::bson::{Binary, Bson, Document, doc, spec::BinarySubtype};

/// The OP_MSG opcode of a wire message header.
const OP_MSG: i32 = 2013;

/// A hook run on every `find` before it is answered.
type OnFind = Box<dyn FnMut(&mut Shelf, &Document) + Send>;

/// What the server lists and finds right now.
#[derive(Default)]
pub(super) struct Shelf {
    pub uuid: Option<Vec<u8>>,
    pub docs: Vec<Document>,
    pub listing_denied: bool,
    pub listing_fails: bool,
    /// The refusal `serverStatus` answers with.
    pub status_refused: Option<Document>,
    pub listed: usize,
    pub view: bool,
    /// The stages of the view; it stands on the collection `base`.
    pub stages: Vec<Document>,
    /// The answers to the next counts; the documents are counted once they run out.
    pub counts: std::collections::VecDeque<i64>,
    /// Whether it says it is a `mongos`.
    pub mongos: bool,
    /// The wire version it speaks.
    pub wire: i32,
    pub finds: usize,
    pub on_find: Option<OnFind>,
    pub cut_find: bool,
    /// The id a change stream's cursor stays open under; 0 closes it at once.
    pub stream_cursor: i64,
    pub cursors_killed: usize,
    /// A change stream opens on a batch that holds an event, unless its pipeline matches none.
    pub busy: bool,
    /// A change stream opens without saying how far its first batch goes.
    pub tokenless: bool,
    /// The batches an open change stream gets next, each with the token it was read up to; an empty one at `00` after them.
    pub stream_batches: std::collections::VecDeque<(Vec<Document>, &'static str)>,
    /// The cluster time `hello` tells.
    pub operation_time: Option<mongodb::bson::Timestamp>,
    /// How long the server takes before it closes a cursor.
    pub kill_takes: std::time::Duration,
    /// The last aggregate that drew a sample.
    pub sampled: Option<Document>,
    /// How long the server works on a command, against the limit the command carries.
    pub works_ms: i64,
}

/// A server on a loopback port, answering from a [`Shelf`].
pub(super) struct FakeMongo {
    port: u16,
    pub shelf: Arc<Mutex<Shelf>>,
}

/// One whole wire message from `from`.
fn read_message(from: &mut TcpStream) -> Option<Vec<u8>> {
    let mut head = [0u8; 4];
    from.read_exact(&mut head).ok()?;
    let len = usize::try_from(i32::from_le_bytes(head)).unwrap();
    let mut message = head.to_vec();
    message.resize(len, 0);
    from.read_exact(&mut message[4..]).ok()?;
    Some(message)
}

/// The command document of an OP_MSG request.
fn command_of(message: &[u8]) -> Option<Document> {
    let opcode = i32::from_le_bytes(message.get(12..16)?.try_into().ok()?);
    (opcode == OP_MSG && *message.get(20)? == 0)
        .then(|| Document::from_reader(&mut &message[21..]).ok())
        .flatten()
}

/// An OP_MSG reply carrying `body`, answering request `to`.
fn reply_message(to: i32, body: &Document) -> Vec<u8> {
    let mut payload = vec![0u8; 4];
    payload.push(0);
    body.to_writer(&mut payload).expect("serialise a reply");
    let mut message = Vec::with_capacity(16 + payload.len());
    message.extend_from_slice(&i32::try_from(16 + payload.len()).unwrap().to_le_bytes());
    message.extend_from_slice(&1i32.to_le_bytes());
    message.extend_from_slice(&to.to_le_bytes());
    message.extend_from_slice(&OP_MSG.to_le_bytes());
    message.extend_from_slice(&payload);
    message
}

/// The reply the shelf gives `command`.
fn answer(shelf: &mut Shelf, db: &str, command: &Document) -> Document {
    let limit = command
        .get("maxTimeMS")
        .and_then(|v| v.as_i64().or(v.as_i32().map(i64::from)));
    if limit.is_some_and(|ms| ms < shelf.works_ms) {
        return doc! {
            "ok": 0.0, "errmsg": "operation exceeded time limit", "code": 50, "codeName": "MaxTimeMSExpired",
        };
    }
    let first = command.keys().next().map(String::as_str).unwrap_or("");
    match first.to_ascii_lowercase().as_str() {
        "ismaster" | "hello" => {
            let mut hello = doc! {
                "ismaster": true, "isWritablePrimary": true, "helloOk": true,
                "maxBsonObjectSize": 16_777_216, "maxMessageSizeBytes": 48_000_000,
                "maxWriteBatchSize": 100_000, "minWireVersion": 0, "maxWireVersion": shelf.wire, "ok": 1.0,
            };
            hello.extend(
                shelf
                    .operation_time
                    .map(|at| ("operationTime".to_string(), at.into())),
            );
            if shelf.mongos {
                hello.insert("msg", "isdbgrid");
            }
            hello
        }
        "getmore" => {
            let (events, token) = shelf
                .stream_batches
                .pop_front()
                .unwrap_or((Vec::new(), "00"));
            doc! { "cursor": {
                "id": shelf.stream_cursor, "ns": format!("{db}.$cmd.aggregate"),
                "nextBatch": events, "postBatchResumeToken": { "_data": token },
            }, "ok": 1.0 }
        }
        "serverstatus" if shelf.status_refused.is_some() => {
            shelf.status_refused.clone().unwrap_or_default()
        }
        "listcollections" if shelf.listing_denied => doc! {
            "ok": 0.0, "errmsg": "not authorized on db to execute command listCollections",
            "code": 13, "codeName": "Unauthorized",
        },
        "listcollections" if shelf.listing_fails => doc! {
            "ok": 0.0, "errmsg": "interrupted at shutdown", "code": 11600, "codeName": "InterruptedAtShutdown",
        },
        "listcollections" => {
            shelf.listed += 1;
            let name = command
                .get_document("filter")
                .and_then(|f| f.get_str("name"))
                .unwrap_or("t")
                .to_string();
            let rows: Vec<Bson> = shelf
                .uuid
                .iter()
                .map(|bytes| {
                    if shelf.view && name != "base" {
                        return Bson::Document(
                            doc! { "name": name.clone(), "type": "view", "options": { "viewOn": "base", "pipeline": shelf.stages.clone() }, "info": { "readOnly": true } },
                        );
                    }
                    let uuid = Binary {
                        subtype: BinarySubtype::Uuid,
                        bytes: bytes.clone(),
                    };
                    Bson::Document(
                        doc! { "name": name.clone(), "type": "collection", "info": { "uuid": uuid } },
                    )
                })
                .collect();
            doc! { "cursor": { "id": 0i64, "ns": format!("{db}.$cmd.listCollections"), "firstBatch": rows }, "ok": 1.0 }
        }
        "find" => {
            shelf.finds += 1;
            if let Some(mut hook) = shelf.on_find.take() {
                hook(shelf, command);
                shelf.on_find = Some(hook);
            }
            let rows: Vec<Bson> = shelf.docs.iter().cloned().map(Bson::Document).collect();
            let coll = command.get_str("find").unwrap_or("t").to_string();
            doc! { "cursor": { "id": 0i64, "ns": format!("{db}.{coll}"), "firstBatch": rows }, "ok": 1.0 }
        }
        "aggregate" => {
            let watch = command
                .get_array("pipeline")
                .ok()
                .and_then(|stages| stages.first())
                .and_then(Bson::as_document)
                .is_some_and(|stage| stage.contains_key("$changeStream"));
            let ns = format!(
                "{db}.{}",
                command.get_str("aggregate").unwrap_or("$cmd.aggregate")
            );
            let samples = command.get_array("pipeline").is_ok_and(|stages| {
                let stage = |b: &Bson| b.as_document().is_some_and(|d| d.contains_key("$sample"));
                stages.iter().any(stage)
            });
            if samples {
                shelf.sampled = Some(command.clone());
                let rows: Vec<Bson> = shelf.docs.iter().cloned().map(Bson::Document).collect();
                doc! { "cursor": { "id": 0i64, "ns": ns, "firstBatch": rows }, "ok": 1.0 }
            } else if watch {
                let none = doc! { "$match": { "operationType": { "$in": [] } } };
                let matches_none = command
                    .get_array("pipeline")
                    .is_ok_and(|stages| stages.contains(&Bson::Document(none)));
                let batch = match shelf.busy && !matches_none {
                    true => vec![Bson::Document(doc! { "_id": { "_data": "01" } })],
                    false => Vec::new(),
                };
                let mut cursor = doc! { "id": shelf.stream_cursor, "ns": ns, "firstBatch": batch };
                if !shelf.tokenless {
                    cursor.insert("postBatchResumeToken", doc! { "_data": "00" });
                }
                doc! { "cursor": cursor, "ok": 1.0 }
            } else {
                let all = i64::try_from(shelf.docs.len()).unwrap_or(i64::MAX);
                let n = shelf.counts.pop_front().unwrap_or(all);
                doc! { "cursor": { "id": 0i64, "ns": ns, "firstBatch": [{ "_id": 1, "n": n }] }, "ok": 1.0 }
            }
        }
        "killcursors" => {
            shelf.cursors_killed += 1;
            doc! { "cursorsKilled": [shelf.stream_cursor], "ok": 1.0 }
        }
        _ => doc! { "ok": 1.0 },
    }
}

/// Serve one client connection until it closes.
fn serve(mut client: TcpStream, shelf: Arc<Mutex<Shelf>>) {
    while let Some(message) = read_message(&mut client) {
        let request_id = i32::from_le_bytes(message[4..8].try_into().expect("request id"));
        let Some(command) = command_of(&message) else {
            continue;
        };
        let db = command.get_str("$db").unwrap_or("db").to_string();
        if command.contains_key("killCursors") {
            let takes = shelf.lock().unwrap().kill_takes;
            std::thread::sleep(takes);
        }
        let (body, cut) = {
            let mut shelf = shelf.lock().unwrap();
            let body = answer(&mut shelf, &db, &command);
            (body, command.contains_key("find") && shelf.cut_find)
        };
        let mut reply = reply_message(request_id, &body);
        if cut {
            reply.truncate(reply.len() - 8);
        }
        if client.write_all(&reply).is_err() || cut {
            break;
        }
    }
}

impl FakeMongo {
    /// A server listing one collection under `uuid` that finds `docs`.
    pub(super) fn serving(uuid: &[u8], docs: Vec<Document>) -> Self {
        let listener = crate::test_stub::bind();
        let port = listener.local_addr().expect("fake server address").port();
        let shelf = Arc::new(Mutex::new(Shelf {
            uuid: Some(uuid.to_vec()),
            docs,
            wire: 17,
            ..Shelf::default()
        }));
        let accepting = shelf.clone();
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let shelf = accepting.clone();
                std::thread::spawn(move || serve(client, shelf));
            }
        });
        Self { port, shelf }
    }

    /// The connection URL of database `db` on this server.
    pub(super) fn url(&self, db: &str) -> String {
        format!(
            "mongodb://127.0.0.1:{}/{db}?directConnection=true&serverSelectionTimeoutMS=5000",
            self.port
        )
    }
}

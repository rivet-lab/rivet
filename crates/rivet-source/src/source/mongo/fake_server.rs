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
    pub listed: usize,
    pub view: bool,
    pub finds: usize,
    pub accepted: usize,
    pub on_find: Option<OnFind>,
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
    let first = command.keys().next().map(String::as_str).unwrap_or("");
    match first.to_ascii_lowercase().as_str() {
        "ismaster" | "hello" => doc! {
            "ismaster": true, "isWritablePrimary": true, "helloOk": true,
            "maxBsonObjectSize": 16_777_216, "maxMessageSizeBytes": 48_000_000,
            "maxWriteBatchSize": 100_000, "minWireVersion": 0, "maxWireVersion": 17, "ok": 1.0,
        },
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
                    if shelf.view {
                        return Bson::Document(
                            doc! { "name": name.clone(), "type": "view", "options": { "viewOn": "base", "pipeline": [] }, "info": { "readOnly": true } },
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
            let window = command.get_document("filter").ok().cloned();
            let descending = command
                .get_document("sort")
                .ok()
                .and_then(|s| s.get("_id"))
                .and_then(int_key)
                .is_some_and(|d| d < 0);
            let limit = command.get("limit").and_then(int_key).filter(|n| *n > 0);
            let rows = found(&shelf.docs, window.as_ref(), descending, limit);
            let coll = command.get_str("find").unwrap_or("t").to_string();
            doc! { "cursor": { "id": 0i64, "ns": format!("{db}.{coll}"), "firstBatch": rows }, "ok": 1.0 }
        }
        "aggregate" => {
            let window = command
                .get_array("pipeline")
                .ok()
                .into_iter()
                .flatten()
                .filter_map(Bson::as_document)
                .find_map(|stage| stage.get_document("$match").ok().cloned());
            let rows: Vec<Bson> = found(&shelf.docs, window.as_ref(), false, None)
                .into_iter()
                .filter_map(|d| d.as_document().and_then(|d| d.get("_id")).cloned())
                .map(|id| Bson::Document(doc! { "_id": id }))
                .collect();
            let coll = command.get_str("aggregate").unwrap_or("t").to_string();
            doc! { "cursor": { "id": 0i64, "ns": format!("{db}.{coll}"), "firstBatch": rows }, "ok": 1.0 }
        }
        _ => doc! { "ok": 1.0 },
    }
}

/// An integer `_id` or bound as `i64`; any other BSON type has no key here.
fn int_key(value: &Bson) -> Option<i64> {
    value.as_i32().map(i64::from).or_else(|| value.as_i64())
}

/// Whether `id` lies inside the `_id` window of `filter` (`$gt`, `$gte`, `$lt`, `$lte` over integer keys).
fn in_window(id: Option<i64>, filter: Option<&Document>) -> bool {
    let Some(cond) = filter.and_then(|f| f.get_document("_id").ok()) else {
        return true;
    };
    let Some(id) = id else {
        return false;
    };
    cond.iter()
        .all(|(op, bound)| match (op.as_str(), int_key(bound)) {
            ("$gt", Some(b)) => id > b,
            ("$gte", Some(b)) => id >= b,
            ("$lt", Some(b)) => id < b,
            ("$lte", Some(b)) => id <= b,
            _ => true,
        })
}

/// The documents of `docs` inside `filter`'s `_id` window, in `_id` order (reversed when `descending`), at most `limit`.
fn found(
    docs: &[Document],
    filter: Option<&Document>,
    descending: bool,
    limit: Option<i64>,
) -> Vec<Bson> {
    let mut hits: Vec<&Document> = docs
        .iter()
        .filter(|d| in_window(d.get("_id").and_then(int_key), filter))
        .collect();
    hits.sort_by_key(|d| d.get("_id").and_then(int_key));
    if descending {
        hits.reverse();
    }
    let take = limit
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(hits.len());
    hits.into_iter()
        .take(take)
        .cloned()
        .map(Bson::Document)
        .collect()
}

/// Serve one client connection until it closes.
fn serve(mut client: TcpStream, shelf: Arc<Mutex<Shelf>>) {
    while let Some(message) = read_message(&mut client) {
        let request_id = i32::from_le_bytes(message[4..8].try_into().expect("request id"));
        let Some(command) = command_of(&message) else {
            continue;
        };
        let db = command.get_str("$db").unwrap_or("db").to_string();
        let body = answer(&mut shelf.lock().unwrap(), &db, &command);
        if client.write_all(&reply_message(request_id, &body)).is_err() {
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
            ..Shelf::default()
        }));
        let accepting = shelf.clone();
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                accepting.lock().unwrap().accepted += 1;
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

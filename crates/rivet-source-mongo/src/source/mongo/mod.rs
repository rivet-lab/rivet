//! **Layer: Execution** — MongoDB source engine (document store).

use crate::answer::Answer;
use crate::error::codes;
use crate::scalar::{to_i64, whole_i64};
use crate::source::mongo::broken_text::Reader;
use crate::source::mongo::errors::{MONGO, Mongo as _};
use anyhow::OrCode as _;
use std::sync::{Arc, Weak};

use arrow::array::{ArrayRef, StringArray};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use futures_util::TryStreamExt;
use mongodb::Client;
use mongodb::action::Action as _;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{Bson, Document, RawDocumentBuf, doc};
use mongodb::options::{ClientOptions, CollectionOptions, ReadConcern};
use tokio::runtime::Runtime;

use crate::config::{MongoConfig, MongoReadConcern, SourceType, TlsConfig};
use crate::error::{ConnectCause, Result, Said};
use crate::secret::Secret;
use crate::source::batch_controller::{AdaptiveBatchController, Held};
use crate::source::catalog::{Catalog, HoldsNull, nullability};
use crate::source::cdc::ReadableColumns;
use crate::source::mongo::document_text::Row;
use crate::source::mongo::id_types::CollectionRead;
use crate::source::mongo::pages::{Built, Pages, Told};
use crate::source::{BatchSink, CursorEdge, ExportRequest, KeySampler, Source};
use crate::sql::TableName;
use crate::types::{ColumnOverrides, RivetType, SourceColumn, TypeMapping};
use crate::unreachable::cause_by_wire;

mod broken_text;
pub(crate) mod cdc;
pub(crate) mod column_grants;
mod doctor;
mod document_text;
mod engine_types;
mod errors;
mod init;
mod interface;
mod pages;
mod preflight;
pub(crate) use document_text::DocumentText;
pub use interface::MongoEngine;
pub(crate) mod id_types;
mod stored;
mod stream_cursor;
use stream_cursor::{HeldStream, PoolTraffic};

/// Map rivet's [`TlsConfig`] onto the mongodb driver's `Tls`, mirroring the SQL engines' posture.
fn tls_to_mongo(cfg: &TlsConfig) -> mongodb::options::Tls {
    use crate::config::TlsMode;
    use mongodb::options::{Tls, TlsOptions};
    if matches!(cfg.mode, TlsMode::Disable) {
        return Tls::Disabled;
    }
    let mode_invalid_cert = matches!(cfg.mode, TlsMode::Require);
    let mut o = TlsOptions::default();
    o.ca_file_path = cfg.ca_file.as_ref().map(std::path::PathBuf::from);
    o.allow_invalid_certificates = Some(mode_invalid_cert || cfg.accept_invalid_certs);
    Tls::Enabled(o)
}

/// One driver client of a server and the tokio runtime that drives it, shared by every session a process holds on that server.
struct SharedClient {
    rt: Runtime,
    client: Client,
    /// Database resolved from the connection URL path (`mongodb://…/<db>`).
    db: String,
    heartbeat: KeptHeartbeat,
    /// What its connection pool does; `None` behind a load balancer.
    traffic: Option<Arc<PoolTraffic>>,
}

/// The server a [`SharedClient`] talks to: its URL and TLS policy.
struct Server {
    url: Secret,
    tls: Option<TlsConfig>,
}

/// The clients this process holds open, each alive while a session of its server is.
static CLIENTS: std::sync::Mutex<Vec<(Server, Weak<SharedClient>)>> =
    std::sync::Mutex::new(Vec::new());

impl SharedClient {
    /// The client a live session of `url` under `tls` holds, else a new one, which has not talked to the server yet.
    fn of(url: &str, tls: Option<&TlsConfig>) -> Result<Arc<Self>> {
        let mut clients = CLIENTS.lock().unwrap_or_else(|e| e.into_inner());
        clients.retain(|(_, held)| held.strong_count() > 0);
        let live = clients
            .iter()
            .filter(|(server, _)| server.url == url && server.tls.as_ref() == tls)
            .find_map(|(_, held)| held.upgrade());
        if let Some(live) = seeded!("mongo-client-per-session", None, live) {
            return Ok(live);
        }
        let fresh = Arc::new(Self::new(url, tls)?);
        let server = Server {
            url: Secret::new(url),
            tls: tls.cloned(),
        };
        clients.push((server, Arc::downgrade(&fresh)));
        Ok(fresh)
    }

    /// A client of `url`; it opens its connections as they are asked for.
    fn new(url: &str, tls: Option<&TlsConfig>) -> Result<Self> {
        let rt = crate::source::driver_runtime(
            "mongodb",
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build(),
        )?;
        let heartbeat = KeptHeartbeat::default();
        let kept = Arc::clone(&heartbeat);
        let (client, db, traffic) = rt.block_on(async {
            let mut opts = ClientOptions::parse(url).await.mongo()?;
            default_server_selection_timeout(&mut opts);
            default_pool_ceiling(&mut opts);
            if let Some(cfg) = tls {
                opts.tls = Some(tls_to_mongo(cfg));
            }
            opts.sdam_event_handler = Some(keep_heartbeat(kept));
            let traffic = PoolTraffic::watched(&mut opts);
            let db = opts.default_database.clone().ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::CONFIG_SOURCE_URL_INVALID,
                    "mongodb url must include a database: mongodb://user:pass@host:port/<db>"
                        .to_string(),
                )
            })?;
            Ok::<_, anyhow::Error>((Client::with_options(opts).mongo()?, db, traffic))
        })?;
        Ok(Self {
            rt,
            client,
            db,
            heartbeat,
            traffic,
        })
    }

    /// Ask the server for a sign of life.
    fn ping(&self) -> Result<()> {
        let db = self.client.database(&self.db);
        let pinged = self
            .rt
            .block_on(async { db.run_command(doc! { "ping": 1 }).await });
        pinged.mongo()?;
        Ok(())
    }
}

/// How long the last session of a server waits for it to close their cursors.
const CLOSE_WITHIN: std::time::Duration = std::time::Duration::from_secs(2);

impl Drop for SharedClient {
    /// Let the driver close its cursors before the runtime its tasks run on ends; every cursor must be dropped by now.
    fn drop(&mut self) {
        if seeded!("mongo-session-ends-before-its-cursors-close", true, false) {
            return;
        }
        let closed = self.client.clone().shutdown();
        let waited = self
            .rt
            .block_on(async { tokio::time::timeout(CLOSE_WITHIN, closed).await });
        if waited.is_err() {
            log::debug!(target: "rivet::source::mongo",
                "mongodb: the server did not close the session within {CLOSE_WITHIN:?}");
        }
    }
}

/// A connected MongoDB session over the process's one client of its server, so the sync `Source` trait can `block_on` every driver call (ADR-0011, mirrors MSSQL/tiberius).
pub struct MongoSession {
    shared: Arc<SharedClient>,
}

impl MongoSession {
    /// Connect + `ping`.
    pub fn connect(url: &str, tls: Option<&TlsConfig>) -> Result<Self> {
        crate::source::require_tls_or_loopback(url, tls)?;
        crate::source::require_readable_ca(tls)?;
        let failed = |heard: &Heartbeat, e| dial_failed(url, is_tls_on(tls), heard, e);
        let shared = SharedClient::of(url, tls).map_err(|e| failed(&Heartbeat::default(), e))?;
        let pinged = shared.ping();
        pinged.map_err(|e| failed(&told_so_far(&shared.heartbeat), e))?;
        Ok(Self { shared })
    }

    pub fn client(&self) -> &Client {
        &self.shared.client
    }
    pub fn db(&self) -> &str {
        &self.shared.db
    }
    /// `driver`, a change stream of this session, as one that is over at the server once dropped.
    fn held<T: serde::de::DeserializeOwned>(
        &self,
        driver: mongodb::change_stream::ChangeStream<T>,
    ) -> HeldStream<T> {
        HeldStream::new(driver, self.shared.traffic.clone())
    }
    /// Drive a future to completion on the client's runtime.
    pub fn block_on<T>(&self, fut: impl std::future::Future<Output = T>) -> T {
        self.shared.rt.block_on(fut)
    }
}

/// What the driver's heartbeats told of the server: server selection reports it as text only.
#[derive(Clone, Default)]
enum Heartbeat {
    /// None completed or failed yet.
    #[default]
    Unheard,
    /// One was answered and none failed.
    Answered,
    /// The driver's error of the last one that failed.
    Failed(mongodb::error::Error),
}

/// The slot the driver's event handler and the session share.
type KeptHeartbeat = Arc<std::sync::Mutex<Heartbeat>>;

/// What the heartbeats told until now; every session of the client may ask.
fn told_so_far(heartbeat: &KeptHeartbeat) -> Heartbeat {
    heartbeat
        .lock()
        .map(|kept| kept.clone())
        .unwrap_or_default()
}

/// A handler that keeps in `slot` what the heartbeats told.
fn keep_heartbeat(
    slot: KeptHeartbeat,
) -> mongodb::event::EventHandler<mongodb::event::sdam::SdamEvent> {
    use mongodb::event::sdam::SdamEvent;
    mongodb::event::EventHandler::callback(move |event| {
        let Ok(mut kept) = slot.lock() else { return };
        if let SdamEvent::ServerHeartbeatFailed(failed) = event {
            *kept = Heartbeat::Failed(failed.failure);
        } else if matches!(event, SdamEvent::ServerHeartbeatSucceeded(_))
            && matches!(*kept, Heartbeat::Unheard)
        {
            *kept = Heartbeat::Answered;
        }
    })
}

/// The error of a dial of `url` that ended with `e` after `heard`; a refusal of the URL itself passes through.
fn dial_failed(url: &str, tls: bool, heard: &Heartbeat, e: anyhow::Error) -> anyhow::Error {
    if crate::error::named_code(&e).is_some() {
        return e;
    }
    let cause = dial_cause(url, tls, heard, &e);
    crate::source::source_dial_failed(SourceType::Mongo, url, cause, Said::of(&e))
}

/// Why the dial of `url` failed: what the server answered, else how its heartbeats ended.
fn dial_cause(url: &str, tls: bool, heard: &Heartbeat, e: &anyhow::Error) -> ConnectCause {
    use mongodb::error::ErrorKind::{Authentication, Command, DnsResolve, ServerSelection};
    const AUTHENTICATION_FAILED: i32 = 18;
    let driver = e
        .chain()
        .find_map(|link| link.downcast_ref::<mongodb::error::Error>());
    let Some(driver) = driver else {
        return ConnectCause::Other;
    };
    match (&*driver.kind, heard) {
        (Authentication { .. }, _) => ConnectCause::LoginRefused,
        (Command(refused), _) if refused.code == AUTHENTICATION_FAILED => {
            ConnectCause::LoginRefused
        }
        (_, Heartbeat::Failed(cause)) => cause_by_heartbeat(url, tls, cause),
        (DnsResolve { .. }, _) => ConnectCause::HostUnknown,
        (ServerSelection { .. }, Heartbeat::Unheard) => ConnectCause::NoAnswer,
        _ => cause_by_wire(&MONGO, url, driver),
    }
}

/// Whether the session's connections are opened under TLS.
fn is_tls_on(tls: Option<&TlsConfig>) -> bool {
    tls.is_some_and(|cfg| matches!(tls_to_mongo(cfg), mongodb::options::Tls::Enabled(_)))
}

/// Why the dial failed, by the driver's error of its failed heartbeat: a peer that closes before its first answer gave none, and under TLS failed the handshake.
fn cause_by_heartbeat(url: &str, tls: bool, cause: &mongodb::error::Error) -> ConnectCause {
    use mongodb::error::ErrorKind::{DnsResolve, Io};
    use std::io::ErrorKind::{InvalidData, UnexpectedEof};
    if matches!(&*cause.kind, DnsResolve { .. }) {
        return ConnectCause::HostUnknown;
    }
    if let Io(io) = &*cause.kind
        && tls
        && matches!(io.kind(), InvalidData | UnexpectedEof)
    {
        return ConnectCause::TlsFailed;
    }
    cause_by_wire(&MONGO, url, cause)
}

/// Cap server selection at 10 s unless the URL sets `serverSelectionTimeoutMS` (the driver's 30 s default made an unreachable or TLS-refusing server take ~90 s to fail).
fn default_server_selection_timeout(opts: &mut ClientOptions) {
    opts.server_selection_timeout
        .get_or_insert(std::time::Duration::from_secs(10));
}

/// Lift the driver's ceiling of 10 connections unless the URL sets `maxPoolSize`: the pool opens one only when none is idle, so the readers at work bound it.
fn default_pool_ceiling(opts: &mut ClientOptions) {
    opts.max_pool_size.get_or_insert(u32::MAX);
}

/// Whether the server refused the command for want of the privilege (code 13, `Unauthorized`).
fn not_allowed(e: &mongodb::error::Error) -> bool {
    matches!(&*e.kind, mongodb::error::ErrorKind::Command(c) if c.code == 13)
}

/// The UUIDs (empty for a view) the database lists under `collection`.
fn list_collection_uuids(session: &MongoSession, collection: &str) -> Result<Option<Vec<Vec<u8>>>> {
    let listed = list_collection(session, collection)?;
    Ok(listed.map(|rows| rows.iter().map(uuid_of_listing).collect()))
}

/// The rows the database lists under the name `collection`; `None` where the account may not list.
fn list_collection(session: &MongoSession, collection: &str) -> Result<Option<Vec<Document>>> {
    let listed = session.block_on(async {
        let mut cursor = session
            .client()
            .database(session.db())
            .list_collections()
            .filter(doc! { "name": collection })
            .await?
            .with_type::<Document>();
        let mut rows = Vec::new();
        while let Some(row) = cursor.try_next().await? {
            rows.push(row);
        }
        Ok::<_, mongodb::error::Error>(rows)
    });
    match listed {
        Ok(rows) => Ok(Some(rows)),
        Err(e) if seeded!("mongo-listing-failure-fails-open", true, not_allowed(&e)) => Ok(None),
        Err(e) => Err(
            anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MONGO, e).context(format!(
                "listing MongoDB collection `{}.{collection}` failed — the run stops rather than \
             read a collection it cannot confirm is the one it started on; run again once the \
             server answers",
                session.db()
            )),
        ),
    }
}

/// The UUID bytes a `listCollections` row carries in `info.uuid`; empty for a view, which lists none.
fn uuid_of_listing(listed: &Document) -> Vec<u8> {
    match listed.get_document("info").ok().and_then(|i| i.get("uuid")) {
        Some(Bson::Binary(b)) => b.bytes.clone(),
        _ => Vec::new(),
    }
}

/// Refuse a collection the database does not list, or lists under another UUID than the run `started` on.
fn refuse_a_missing_collection(
    db: &str,
    collection: &str,
    listed: Option<&[Vec<u8>]>,
    started: Option<&[u8]>,
) -> Result<()> {
    let Some(listed) = listed else {
        return Ok(());
    };
    match (listed.first(), started) {
        (None, None) => crate::rivet_bail!(
            crate::error::codes::SOURCE_COLLECTION_NOT_FOUND,
            "MongoDB collection `{db}.{collection}` does not exist — an export of it would \
             succeed with 0 rows and a full load would then empty the warehouse table. Check \
             the `table:` name (a dotted collection name is written whole)."
        ),
        (None, Some(_)) => crate::rivet_bail!(
            crate::error::codes::SOURCE_COLLECTION_NOT_FOUND,
            "MongoDB collection `{db}.{collection}` was dropped while the run read it — the \
             documents read so far are not the collection, and a run that ended here would be \
             marked complete. Create the collection again with its documents, then run again."
        ),
        (Some(now), Some(then)) if now.as_slice() != then => crate::rivet_bail!(
            crate::error::codes::SOURCE_COLLECTION_NOT_FOUND,
            "MongoDB collection `{db}.{collection}` was dropped and created again while the \
             run read it — the documents read so far are not the collection it holds now. Run \
             again."
        ),
        _ => Ok(()),
    }
}

impl MongoSession {
    /// Refuse a collection the database does not list, by the rule [`MongoSource::export`] refuses it by.
    pub fn require_collection(&self, collection: &str) -> Result<()> {
        let listed = list_collection_uuids(self, collection)?;
        refuse_a_missing_collection(self.db(), collection, listed.as_deref(), None)
    }

    /// The incarnation of `collection` as the database lists it now.
    pub fn collection_incarnation(&self, collection: &str) -> Result<Option<String>> {
        let listed = list_collection_uuids(self, collection)?;
        Ok(listed
            .as_deref()
            .and_then(<[_]>::first)
            .filter(|uuid| !uuid.is_empty())
            .map(|uuid| crate::types::hex_bytes(uuid)))
    }
}

/// The documents with the least and the greatest `_id` of a collection, none for an empty one.
type IdSpan = Option<(Document, Document)>;

/// The documents a whole read asks for at a time, more than a reply of 16 MB holds of most: the server's own first batch is 101 documents and costs a second exchange.
const FIRST_BATCH_DOCS: u32 = 100_000;

/// MongoDB source over a [`MongoSession`], carrying the resolved `source.mongo:` read options `export` applies.
pub(crate) struct MongoSource {
    session: MongoSession,
    /// How the `document` column is written.
    text: DocumentText,
    /// Scan under `readConcern: snapshot` (point-in-time; 5.0+ replica set).
    snapshot: bool,
    /// Set `noCursorTimeout` on the scan cursor.
    no_cursor_timeout: bool,
    /// The id span of each collection [`Self::ensure_uniform_id_type`] vetted for the pages of this export.
    vetted: std::collections::HashMap<String, IdSpan>,
    /// The UUID each collection was listed under when this source first read it.
    started_as: std::collections::HashMap<String, Vec<u8>>,
    /// The collections whose last listing this source confirmed and no read has used since.
    confirmed: std::collections::HashSet<String>,
    /// What the server says of itself, once asked.
    told: std::cell::OnceCell<Told>,
    /// What each relation whose `_id` may repeat is built of, once asked.
    built: std::collections::HashMap<String, Built>,
    /// The limit of a count asked outside an export (0 = no limit).
    question_timeout_s: u64,
}

impl MongoSource {
    /// Connect, resolving the optional `source.mongo:` read options (absent ⇒ relaxed JSON, server read concern, cursor kept alive).
    pub(crate) fn connect(
        url: &str,
        tls: Option<&TlsConfig>,
        cfg: Option<&MongoConfig>,
    ) -> Result<Self> {
        let session = MongoSession::connect(url, tls)?;
        let (text, snapshot, no_cursor_timeout) = match cfg {
            None => (DocumentText::default(), false, true),
            Some(c) => (
                DocumentText::of(c),
                matches!(c.read_concern, MongoReadConcern::Snapshot),
                c.no_cursor_timeout,
            ),
        };
        Ok(Self {
            session,
            text,
            snapshot,
            no_cursor_timeout,
            vetted: std::collections::HashMap::new(),
            question_timeout_s: 0,
            started_as: std::collections::HashMap::new(),
            confirmed: std::collections::HashSet::new(),
            told: std::cell::OnceCell::new(),
            built: std::collections::HashMap::new(),
        })
    }

    /// Refuse `collection` when it is gone or listed under another UUID than this source first saw.
    pub(crate) fn confirm_collection(&mut self, collection: &str) -> Result<()> {
        let listed = list_collection_uuids(&self.session, collection)?;
        let refusal = refuse_a_missing_collection(
            self.session.db(),
            collection,
            listed.as_deref(),
            seeded!(
                "mongo-collection-uuid-not-compared",
                None,
                self.started_as.get(collection).map(Vec::as_slice)
            ),
        );
        let refusal = seeded!(
            "collection-refusal-uncoded-on-run",
            refusal.map_err(|e| crate::seeded::uncoded(e.to_string())),
            refusal
        );
        refusal?;
        if let Some(uuid) = listed.as_deref().and_then(<[_]>::first) {
            self.started_as
                .entry(collection.to_string())
                .or_insert_with(|| uuid.clone());
        }
        self.confirmed.insert(collection.to_string());
        Ok(())
    }

    /// Confirm `collection` before a read, unless the listing that ended the last read already did.
    fn confirm_before_read(&mut self, collection: &str) -> Result<()> {
        if self.confirmed.remove(collection) {
            return Ok(());
        }
        self.confirm_collection(collection)
    }

    /// Read `collection` only as the incarnation (UUID in hex) a stored cursor was written against.
    pub(crate) fn pin_incarnation(&mut self, collection: &str, incarnation: &str) {
        if let Some(uuid) = crate::source::cdc::value::decode_hex(incarnation) {
            self.started_as
                .entry(collection.to_string())
                .or_insert(uuid);
        }
    }

    /// The min and max `_id` of `collection` by BSON sort order, or `None` if it is empty.
    fn id_span(&self, collection: &str) -> Result<IdSpan> {
        id_types::id_span_on(&self.session, collection)
    }

    /// Guard against silent loss on a heterogeneous-`_id` collection, by the span `asked` for already or asked now, which it returns.
    pub(crate) fn ensure_uniform_id_type(
        &self,
        collection: &str,
        asked: Option<IdSpan>,
    ) -> Result<IdSpan> {
        let span = asked.map_or_else(|| self.id_span(collection), Ok)?;
        if let Some((lo, hi)) = &span
            && let Some(hi_id) = hi.get("_id")
        {
            let lo_id = lo.get("_id").unwrap_or(&Bson::Null);
            seekable_id_span(collection, lo_id, hi_id)?;
        }
        Ok(span)
    }

    /// Guard the order of the pages of `collection` once an export, and keep the span for the pages after.
    fn vet_pages(&mut self, collection: &str, asked: Option<IdSpan>, limit_s: u64) -> Result<()> {
        let span = self.ensure_uniform_id_type(collection, asked)?;
        if let Some((lo, hi)) = &span
            && !self.vetted.contains_key(collection)
            && !self.has_uuid(collection)
            && self.hides_built_ids()
        {
            let built = self.built_of(collection)?;
            if built.sets {
                self.refuse_an_unfound_id(collection, hi, limit_s)?;
            }
            if built.sets && built.unites {
                self.refuse_an_unfound_source(collection, lo, limit_s)?;
            }
        }
        self.vetted.insert(collection.to_string(), span);
        Ok(())
    }

    /// Whether `collection` can give one `_id` in several documents: only the unique index of an unsharded collection rules it out. A view and a time series collection are listed without a UUID, and behind a `mongos` the index holds one shard alone.
    fn ids_may_repeat(&self, collection: &str) -> bool {
        let one_index = self.has_uuid(collection) && !self.told().mongos;
        seeded!("mongo-repeated-ids-paged", false, !one_index)
    }

    /// Whether `collection` is listed with a UUID, as neither a view nor a time series collection is.
    fn has_uuid(&self, collection: &str) -> bool {
        let uuid = self.started_as.get(collection);
        uuid.is_some_and(|uuid| !uuid.is_empty())
    }

    /// Refuse `collection` where the server does not find, by its `_id`, the document it gave last, `hi`, and a read without a filter still gives it: MongoDB before 7.0 finds no document by an `_id` a view builds with `$set`, so every page after the first would be empty.
    fn refuse_an_unfound_id(&self, collection: &str, hi: &Document, limit_s: u64) -> Result<()> {
        let Some(id) = hi.get("_id") else {
            return Ok(());
        };
        let found = self.count_id(collection, id, 1, limit_s)? > 0;
        if seeded!("mongo-unfound-id-paged", true, found)
            || !self.gives_id(collection, id, limit_s)?
        {
            return Ok(());
        }
        let given = format!(
            "a document with the `_id` {}",
            id.clone().into_relaxed_extjson()
        );
        Err(unfound(collection, &given))
    }

    /// Refuse a view of several sources where the server finds fewer documents by `_id` than a read without a filter gives, `lo` the first: a source whose `_id` it does not find is missing from every page after the first. The two counts are taken in both orders, so writes between them stop nothing.
    fn refuse_an_unfound_source(
        &self,
        collection: &str,
        lo: &Document,
        limit_s: u64,
    ) -> Result<()> {
        let from = doc! { "_id": { "$gte": lo.get("_id").cloned().unwrap_or(Bson::Null) } };
        if seeded!("mongo-unfound-id-paged", true, false) {
            return Ok(());
        }
        let every = || self.count_matching(collection, doc! {}, limit_s);
        let by_id = || self.count_matching(collection, from.clone(), limit_s);
        let (given, found) = (every()?, by_id()?);
        if found >= given || by_id()? >= every()? {
            return Ok(());
        }
        let lost = given - found;
        Err(unfound(
            collection,
            &format!("{lost} documents with an `_id`"),
        ))
    }

    /// What the views under `relation` are built of, asked once an export; an account that may not list collections cannot tell, so all of it may be there.
    fn built_of(&mut self, relation: &str) -> Result<Built> {
        if let Some(built) = self.built.get(relation) {
            return Ok(*built);
        }
        let mut built = Built::default();
        let mut left = vec![relation.to_string()];
        let mut seen = std::collections::HashSet::new();
        while let Some(name) = left.pop() {
            let Some(listed) = list_collection(&self.session, &name)? else {
                built = Built::UNTOLD;
                break;
            };
            let under = listed.iter().flat_map(|row| built.take(row));
            left.extend(under.filter(|name| seen.insert(name.clone())));
            if !self.hides_built_ids() {
                break;
            }
        }
        self.built.insert(relation.to_string(), built);
        Ok(built)
    }

    /// The documents of `collection` that `filter` leaves, counted by the server.
    fn count_matching(&self, collection: &str, filter: Document, limit_s: u64) -> Result<u64> {
        let coll = self.documents(collection);
        let count = coll
            .count_documents(filter)
            .optional(server_limit(limit_s), |read, t| read.max_time(t));
        self.session.block_on(async { count.await }).within(limit_s)
    }

    /// How many documents of `collection` the server finds by `id`, counted up to `most`.
    fn count_id(&self, collection: &str, id: &Bson, most: usize, limit_s: u64) -> Result<usize> {
        let coll = self.documents(collection);
        let found = coll
            .find(doc! { "_id": { "$eq": id.clone() } })
            .projection(doc! { "_id": 1 })
            .limit(to_i64(most))
            .optional(server_limit(limit_s), |read, t| read.max_time(t));
        let found = self
            .session
            .block_on(async { found.await?.try_collect::<Vec<_>>().await });
        Ok(found.within(limit_s)?.len())
    }

    /// Whether a read of all of `collection` gives a document with `id`, compared here.
    fn gives_id(&self, collection: &str, id: &Bson, limit_s: u64) -> Result<bool> {
        let coll = self.documents(collection);
        let all = coll
            .find(doc! {})
            .projection(doc! { "_id": 1 })
            .optional(server_limit(limit_s), |read, t| read.max_time(t));
        self.session.block_on(async {
            let mut all = all.await.within(limit_s)?;
            while let Some(given) = all.try_next().await.within(limit_s)? {
                if stored_id(&given)?.as_ref() == Some(id) {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }

    /// The documents of `collection`, as the server sends them.
    fn documents(&self, collection: &str) -> mongodb::Collection<RawDocumentBuf> {
        let db = self.session.client().database(self.session.db());
        db.collection(collection)
    }

    /// What the server says of itself, asked once; one that does not say may be either.
    fn told(&self) -> Told {
        *self.told.get_or_init(|| {
            let (client, db) = (self.session.client(), self.session.db());
            let told = self.session.block_on(cdc::server_identity(client, db));
            told.map_or(Told::UNTOLD, |hello| Told::of(&hello))
        })
    }

    /// Whether the server is one that finds no document by an `_id` a view builds by `$set`: a defect of MongoDB before 7.0.
    fn hides_built_ids(&self) -> bool {
        self.told().before_7
    }

    /// Refuse a page of `collection` that took `taken` documents of its last `_id` where the server holds more that are equal to it, as `1` and `1.0` are: the next page seeks past them.
    fn refuse_a_split_id(
        &self,
        collection: &str,
        (last, taken): (&Bson, usize),
        limit_s: u64,
    ) -> Result<()> {
        let sharing = self.count_id(collection, last, taken + 1, limit_s)?;
        if sharing <= taken {
            return Ok(());
        }
        Err(pages::split(collection, last))
    }

    /// Read the pages `read` asks for into `out`, each to the last document of the `_id` it ends on, and give the last `_id`.
    fn read_whole_ids(
        &mut self,
        read: &Pages<'_>,
        page: usize,
        after: Option<Bson>,
        out: &mut Documents<'_>,
    ) -> Result<Option<Bson>> {
        let (mut after, mut last) = (after, None);
        loop {
            let left = page - out.total;
            let end = self
                .session
                .block_on(read.groups(after.as_ref(), left, out))?;
            if end.any {
                last = end.last;
            }
            let Some(id) = &last else {
                return Ok(None);
            };
            if let Some(handed) = end.inside {
                let found = self.session.block_on(read.group(id, handed, out))?;
                if found == 0 {
                    self.refuse_an_unfound_id(
                        read.name,
                        &doc! { "_id": id.clone() },
                        read.limit_s,
                    )?;
                }
                if out.total < page {
                    after.clone_from(&last);
                    continue;
                }
            }
            if let Some(next) = &end.next
                && id_types::may_be_one(id, next, self.built_of(read.name)?.collated)
            {
                self.refuse_a_split_id(read.name, (id, end.taken), read.limit_s)?;
            }
            return Ok(last);
        }
    }

    /// The blob mappings of `read`, the flat `_id` labelled as of many types beside its type, else by the BSON types its collection holds, when the `_id` is not overridden, and the span that takes: the `known` one or one asked now.
    fn flat_mappings(
        &self,
        read: Option<CollectionRead<'_>>,
        overrides: &ColumnOverrides,
        known: Option<IdSpan>,
    ) -> Result<(Vec<TypeMapping>, Option<IdSpan>)> {
        let mut mappings = blob_mappings(overrides, read.is_some_and(|read| read.typed))?;
        let mut told = known;
        if let Some(CollectionRead { collection: c, .. }) = read
            && let Some(id) = mappings.first_mut()
            && id.rivet_type == RivetType::String
        {
            if read.is_some_and(|read| read.typed) {
                let (native, fidelity) = id_types::MIXED_LABEL;
                id.source_native_type = native.to_string();
                id.fidelity = fidelity;
                return Ok((mappings, told));
            }
            let span = match told.take() {
                Some(span) => span,
                None => self.id_span(c)?,
            };
            if let Some((lo, hi)) = told.insert(span)
                && let (Some(lo_id), Some(hi_id)) = (lo.get("_id"), hi.get("_id"))
            {
                let (native, fidelity) = id_types::flat_id_label(lo_id, hi_id);
                id.source_native_type = native.to_string();
                id.fidelity = fidelity;
            }
        }
        Ok((mappings, told))
    }

    /// Advisory sibling of [`Self::ensure_uniform_id_type`] for the **full-scan** path (no `page_size`, no `parallel`).
    pub(crate) fn warn_if_heterogeneous_id(&self, collection: &str, asked: Option<IdSpan>) {
        let span = asked.or_else(|| self.id_span(collection).ok());
        let Some(Some((lo, hi))) = span else {
            return;
        };
        if let (Some(lo_id), Some(hi_id)) = (lo.get("_id"), hi.get("_id"))
            && id_types_collide(lo_id, hi_id)
        {
            log::warn!(target: "rivet::source::mongo",
                "collection '{collection}' has heterogeneous `_id` types ({:?} … {:?}): {}",
                lo_id.element_type(),
                hi_id.element_type(),
                hetero_id_guidance()
            );
        }
    }

    /// Refuse once per source a collection whose `_id`s no range read can seek whole.
    fn guard_id_type(&mut self, collection: &str, limit_s: u64) -> Result<()> {
        if !self.vetted.contains_key(collection) {
            self.vet_pages(collection, None, limit_s)?;
        }
        Ok(())
    }

    /// The row count `sql` asks for, counted within `limit_s` seconds (0 = no limit); `None` for any other question.
    fn counted_within(&self, sql: &crate::sql::Statement, limit_s: u64) -> Result<Option<String>> {
        if !sql.to_ascii_lowercase().contains("count(") {
            return Ok(None);
        }
        let Some(coll_name) = last_from_identifier(sql) else {
            return Ok(None);
        };
        let n = self
            .count_matching(coll_name, doc! {}, limit_s)
            .map_err(crate::error::StatementDurationTimeout::of_a_question)?;
        Ok(Some(n.to_string()))
    }

    /// The `_id`s of a random sample of `collection` between the bounds of `window`, in order; without a `floor` the server draws it by its random cursor.
    fn sampled_ids(
        &self,
        collection: &str,
        window: Document,
        floor: bool,
        n: usize,
        limit_s: u64,
    ) -> Result<Vec<Bson>> {
        let sample = doc! { "$sample": { "size": sample_size(n) } };
        let within = doc! { "$match": window };
        let (first, second) = if floor {
            (within, sample)
        } else {
            (sample, within)
        };
        let coll = self
            .session
            .client()
            .database(self.session.db())
            .collection::<RawDocumentBuf>(collection);
        self.session.block_on(async move {
            let mut cursor = coll
                .aggregate([
                    first,
                    second,
                    doc! { "$sort": { "_id": 1 } },
                    doc! { "$project": { "_id": 1 } },
                ])
                .optional(server_limit(limit_s), |read, t| read.max_time(t))
                .await
                .within(limit_s)?
                .with_type::<RawDocumentBuf>();
            let mut ids = Vec::new();
            while let Some(raw) = cursor.try_next().await.within(limit_s)? {
                let d = broken_text::document(&raw, Reader::Collection(collection))?;
                ids.extend(d.get("_id").cloned());
            }
            Ok(ids)
        })
    }
}

/// The refusal of pages over `collection`, which gives `documents` the server does not find by it.
fn unfound(collection: &str, documents: &str) -> anyhow::Error {
    crate::error::coded(
        codes::SOURCE_KEYSET_KEY_UNORDERED,
        format!(
            "'{collection}' gives {documents} that this MongoDB server does not find by it, as \
             versions before 7.0 do with an `_id` a view builds by `$set`: a page after the first \
             would not hold them. Remove `page_size`, `resume` and `parallel` to read it with a \
             single cursor, or build the `_id` of the view with `$project`."
        ),
    )
}

/// The limit a read of `limit_s` seconds gives the server; `None` for 0, no limit.
fn server_limit(limit_s: u64) -> Option<std::time::Duration> {
    (limit_s > 0 && seeded!("mongo-statement-timeout-not-sent", false, true))
        .then(|| std::time::Duration::from_secs(limit_s))
}

/// How many documents a sample draws to cut a read into `parts` ranges.
fn sample_size(parts: usize) -> i64 {
    to_i64((parts * 250).clamp(2000, 50_000))
}

impl KeySampler for MongoSource {
    fn key_ceiling(
        &mut self,
        relation: &str,
        anchor: Option<&str>,
        limit_s: u64,
    ) -> Result<Option<String>> {
        self.confirm_collection(relation)?;
        self.guard_id_type(relation, limit_s)?;
        let after = anchor.map(decode_id_cursor).transpose()?;
        let coll = self
            .session
            .client()
            .database(self.session.db())
            .collection::<RawDocumentBuf>(relation);
        let newest = coll
            .find_one(id_filter("$gt", after.as_ref(), None))
            .sort(doc! { "_id": -1 })
            .projection(doc! { "_id": 1 })
            .optional(server_limit(limit_s), |read, t| read.max_time(t));
        let newest = self
            .session
            .block_on(async { newest.await })
            .within(limit_s)?;
        let reading = Reader::Collection(relation);
        let newest = newest.map(|raw| broken_text::document(&raw, reading));
        newest
            .transpose()?
            .and_then(|d| d.get("_id").map(encode_id_cursor))
            .transpose()
    }

    fn key_bounds(
        &mut self,
        relation: &str,
        parts: usize,
        floor: Option<&str>,
        ceil: Option<&str>,
        limit_s: u64,
    ) -> Result<Vec<String>> {
        self.confirm_collection(relation)?;
        self.guard_id_type(relation, limit_s)?;
        if parts < 2 {
            return Ok(Vec::new());
        }
        let after = floor.map(decode_id_cursor).transpose()?;
        let last = ceil.map(decode_id_cursor).transpose()?;
        let window = id_filter("$gt", after.as_ref(), last.as_ref());
        let ids = self.sampled_ids(relation, window, after.is_some(), parts, limit_s)?;
        let cuts = (1..parts).filter_map(|i| ids.get(i * ids.len() / parts));
        let mut bounds = cuts
            .filter(|cut| last.as_ref() != Some(*cut))
            .map(encode_id_cursor)
            .collect::<Result<Vec<_>>>()?;
        bounds.dedup();
        Ok(bounds)
    }

    fn read_incarnation(&self, relation: &str) -> Option<String> {
        self.started_as
            .get(relation)
            .map(|uuid| crate::types::hex_bytes(uuid))
    }
}

/// The fixed columns of the JSON-blob model, with the type of the `_id` when `typed`, each retyped by its `columns:` override where the override table reads that pair.
fn blob_mappings(overrides: &ColumnOverrides, typed: bool) -> Result<Vec<TypeMapping>> {
    let type_of_id = crate::types::key_type_native("_id");
    [
        Some(("_id", "objectid", false, RivetType::String)),
        typed.then_some((
            id_types::ID_TYPE,
            type_of_id.as_str(),
            false,
            RivetType::String,
        )),
        Some(("document", "document", true, RivetType::Json)),
    ]
    .into_iter()
    .flatten()
    .map(|(name, native, nullable, detected)| {
        let t = crate::types::override_table::resolve_column(
            &MongoEngine,
            overrides,
            name,
            native,
            || detected,
        )?;
        Ok(TypeMapping::from_source(
            &SourceColumn::simple(name, native, nullable),
            t,
        ))
    })
    .collect()
}

/// Arrow schema for the JSON-blob model of `mappings`.
fn blob_schema(mappings: &[TypeMapping]) -> Result<SchemaRef> {
    let fields = mappings
        .iter()
        .map(|m| {
            crate::types::build_arrow_field(m).ok_or_else(|| {
                crate::error::coded(
                    codes::INTERNAL_TYPE_BUILDER,
                    format!("mongo: column `{}` has no Arrow type", m.column_name),
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// The `_id` the stored document `raw` holds.
fn stored_id(raw: &RawDocumentBuf) -> Result<Option<Bson>> {
    let id = raw.get("_id").or_code(&codes::SOURCE_QUERY_FAILED)?;
    id.map(document_text::bson_of).transpose()
}

/// Stringify a document `_id` for the `_id` column.
fn id_to_string(id: Option<&Bson>) -> String {
    match id {
        Some(Bson::ObjectId(oid)) => oid.to_hex(),
        Some(Bson::String(s)) => s.clone(),
        Some(other) => other.clone().into_relaxed_extjson().to_string(),
        None => String::new(),
    }
}

/// Encode a BSON `_id` as a lossless, engine-decodable keyset token.
fn seekable_id_span(collection: &str, lo_id: &Bson, hi_id: &Bson) -> Result<()> {
    for id in [lo_id, hi_id] {
        if is_id_nan(id) {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_KEYSET_KEY_UNORDERED,
                "collection '{collection}' has a NaN `_id`: MongoDB range \
                 operators never match NaN, so keyset paging / parallel \
                 ranges would silently skip documents. Remove `page_size`, \
                 `resume` and `parallel` to use a full ordered scan (a single \
                 cursor reads every document), or fix the `_id`."
            );
        }
    }
    if id_types_collide(lo_id, hi_id) {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_KEYSET_KEY_UNORDERED,
            "collection '{collection}' has heterogeneous `_id` types \
             ({:?} … {:?}): MongoDB keyset paging seeks with `$gt`, which is \
             BSON-type-bracketed and would silently skip every `_id` type but \
             one. Remove `page_size`, `resume` and `parallel` to use a full ordered \
             scan (a single cursor crosses BSON types), or normalise `_id` to one type.",
            lo_id.element_type(),
            hi_id.element_type(),
        );
    }
    Ok(())
}

fn is_id_nan(id: &Bson) -> bool {
    #[expect(clippy::wildcard_enum_match_arm)]
    match id {
        Bson::Double(f) => f.is_nan(),
        Bson::Decimal128(d) => d.to_string().to_ascii_lowercase().contains("nan"),
        _ => false,
    }
}

fn id_bracket(v: &Bson) -> Option<u8> {
    #[expect(clippy::wildcard_enum_match_arm)]
    Some(match v {
        Bson::Double(_) | Bson::Int32(_) | Bson::Int64(_) | Bson::Decimal128(_) => 0,
        Bson::Null => 1,
        Bson::String(_) | Bson::Symbol(_) => 2,
        Bson::Document(_) => 3,
        Bson::Array(_) => 4,
        Bson::Binary(_) => 5,
        Bson::ObjectId(_) => 6,
        Bson::Boolean(_) => 7,
        Bson::DateTime(_) => 8,
        Bson::Timestamp(_) => 9,
        Bson::RegularExpression(_) => 10,
        _ => return None,
    })
}

/// Whether two `_id` values fall in DIFFERENT keyset brackets — i.e.
fn id_types_collide(lo: &Bson, hi: &Bson) -> bool {
    match (id_bracket(lo), id_bracket(hi)) {
        (Some(a), Some(b)) => a != b,
        _ => true,
    }
}

/// The shared tail of the heterogeneous-`_id` warning (batch full scan and CDC both emit it).
pub(super) fn hetero_id_guidance() -> &'static str {
    "the flat `_id` column renders different BSON types to possibly-colliding text \
     (int 1001 and string \"1001\" both become \"1001\"), so a merge keyed on `_id` \
     conflates distinct documents. In YOUR OWN queries over these rows, key on the \
     typed `document._id` (see docs/reference/mongodb.md#consuming-in-the-warehouse). \
     A `mode: cdc` stream with a keyed `load:` block whose baseline is taken over mixed \
     types delivers the type of each `_id` in the column `_id_type` and keys on both"
}

/// The document `_id` as the stored cursor token.
fn encode_id_cursor(id: &Bson) -> Result<String> {
    let mut buf = Vec::new();
    doc! { "_id": id.clone() }
        .to_writer(&mut buf)
        .or_code(&codes::INTERNAL_SOURCE_INVARIANT)?;
    Ok(bytes_to_hex(&buf))
}

/// Lower-case hex of raw bytes — the string half of the BSON-token round-trip (paired with [`hex_to_bytes`]), used to carry a lossless BSON value across a string-typed seam (the keyset cursor and the CDC resume token).
pub(super) fn bytes_to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Inverse of [`encode_id_cursor`].
fn decode_id_cursor(token: &str) -> Result<Bson> {
    if let Ok(bytes) = hex_to_bytes(token)
        && let Ok(doc) = Document::from_reader(&bytes[..])
        && let Some(id) = doc.get("_id")
    {
        return Ok(id.clone());
    }
    ObjectId::parse_str(token)
        .map(Bson::ObjectId)
        .map_err(|_not_an_id| {
            crate::error::coded(
                crate::error::codes::STATE_CURSOR_INCOMPARABLE,
                format!(
                    "MongoDB keyset cursor '{token}' is neither a typed token nor ObjectId hex"
                ),
            )
        })
}

fn hex_to_bytes(s: &str) -> Result<Vec<u8>> {
    if !s.is_ascii() {
        crate::rivet_bail!(
            crate::error::codes::STATE_CURSOR_INCOMPARABLE,
            "invalid hex cursor token (non-ASCII)"
        );
    }
    if !s.len().is_multiple_of(2) {
        crate::rivet_bail!(
            crate::error::codes::STATE_CURSOR_INCOMPARABLE,
            "odd-length hex cursor token"
        );
    }
    (0..s.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(s.get(i..i + 2).unwrap_or_default(), 16).map_err(|e| {
                crate::error::coded(
                    crate::error::codes::STATE_CURSOR_INCOMPARABLE,
                    e.to_string(),
                )
            })
        })
        .collect()
}

/// Where the documents of a read go: a batch as soon as those held are one.
struct Documents<'a> {
    schema: SchemaRef,
    most: usize,
    held: Held<Row>,
    total: usize,
    pace: AdaptiveBatchController,
    sink: &'a mut dyn BatchSink,
}

impl Documents<'_> {
    /// Takes in one document, and hands a batch on when it is full.
    fn take(&mut self, row: Row) -> Result<()> {
        self.total += 1;
        let bytes = row.cells().map(str::len).sum();
        if self.held.takes(row, bytes, self.most) {
            self.emit()?;
        }
        Ok(())
    }

    /// Hands the documents held to the sink as one batch and pauses for them; none held are no batch.
    fn emit(&mut self) -> Result<()> {
        if self.held.rows().is_empty() {
            return Ok(());
        }
        let rows = self.held.rows();
        let columns = (0..self.schema.fields().len())
            .map(|col| -> ArrayRef {
                let cells = rows.iter().map(|row| row.cells().nth(col));
                Arc::new(cells.collect::<StringArray>())
            })
            .collect();
        let batch = RecordBatch::try_new(self.schema.clone(), columns)
            .or_code(&codes::INTERNAL_TYPE_BUILDER)?;
        document_text::MongoCellSource(self.held.rows()).verify(&batch, &self.schema)?;
        self.held.clear();
        self.sink.on_batch(&batch)?;
        if !seeded!("mongo-read-takes-no-pause", true, false) {
            self.pace.throttle(batch.num_rows());
        }
        Ok(())
    }
}

/// The read `query` asks for, or its refusal when it is not a whole collection.
fn whole_collection(query: &str) -> Result<CollectionRead<'_>> {
    CollectionRead::of(query).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::CONFIG_SOURCE_OPTION_UNSUPPORTED,
            format!(
                "MongoDB source supports only `table: <collection>` with `mode: full` — a \
                 hand-written `query:` or a filtered/wrapped form has no MongoDB equivalent. \
                 Got query: {query}"
            ),
        )
    })
}

impl Catalog for MongoSource {
    /// The JSON-blob model has a fixed schema; the flat `_id` is labelled by the BSON types the named collection holds.
    fn type_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>> {
        self.flat_mappings(CollectionRead::of(query), column_overrides, None)
            .map(|(mappings, _)| mappings)
    }

    fn statement_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        self.type_mappings(query, column_overrides)
    }

    fn primary_key(&mut self, _table: TableName<'_>) -> Result<Option<Vec<String>>> {
        Ok(Some(vec!["_id".to_string()]))
    }

    fn readable_columns(&mut self, table: TableName<'_>) -> Result<Option<ReadableColumns>> {
        column_grants::readable_columns_for_batch(&self.session, table.as_written()).map(Some)
    }

    fn column_nullable(
        &mut self,
        _query: &crate::sql::Statement,
        _column: &str,
    ) -> Result<Answer<(), HoldsNull>> {
        Ok(nullability(None))
    }

    fn finer_than_microsecond_columns(&mut self, _table: TableName<'_>) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn finer_than_microsecond_in_query(
        &mut self,
        _query: &crate::sql::Statement,
    ) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn refuse_read(
        &mut self,
        query: &crate::sql::Statement,
        _cursor: Option<&crate::source::cursor_plan::IncrementalCursorPlan>,
    ) -> Result<()> {
        let CollectionRead { collection, .. } = whole_collection(query)?;
        if seeded!("mongo-missing-collection-admitted", true, false) {
            return Ok(());
        }
        self.session.require_collection(collection)
    }

    fn native_column_types(&mut self, _table: TableName<'_>) -> Result<Vec<(String, String)>> {
        Ok(Vec::new())
    }

    fn filled_without_a_change(
        &mut self,
        _table: TableName<'_>,
        _added: &[String],
        _under_grants: bool,
    ) -> Result<Vec<crate::source::catalog::Filled>> {
        Ok(Vec::new())
    }

    fn held_by_older_rows(
        &mut self,
        _table: TableName<'_>,
        _added: &[String],
    ) -> Result<Vec<crate::source::catalog::Filled>> {
        Ok(Vec::new())
    }

    fn column_marks(
        &mut self,
        _table: TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnMark>> {
        Ok(Vec::new())
    }

    fn captured_relations(
        &mut self,
        _captured: &[String],
    ) -> Result<Vec<Option<Vec<crate::sql::NamePart>>>> {
        Ok(Vec::new())
    }

    fn schemas_of(
        &mut self,
        _relations: &[Vec<crate::sql::NamePart>],
    ) -> Result<Vec<Option<crate::sql::FoundRelation>>> {
        Ok(Vec::new())
    }

    fn captured_facts(
        &mut self,
        _tables: &[crate::source::catalog::CapturedTable],
    ) -> Result<Vec<Option<crate::source::catalog::CapturedFacts>>> {
        Ok(Vec::new())
    }
}

/// The documents past `after`, up to `last` with it.
fn id_filter(past: &str, after: Option<&Bson>, last: Option<&Bson>) -> Document {
    let mut cond = Document::new();
    if let Some(id) = after {
        cond.insert(past, id.clone());
    }
    if let Some(id) = last {
        cond.insert("$lte", id.clone());
    }
    if cond.is_empty() {
        doc! {}
    } else {
        doc! { "_id": cond }
    }
}

/// The collection `name`, read as of one moment when `snapshot`.
fn opened(
    db: &mongodb::Database,
    name: &str,
    snapshot: bool,
) -> mongodb::Collection<RawDocumentBuf> {
    let concern = snapshot.then(ReadConcern::snapshot);
    let options = CollectionOptions::builder().read_concern(concern).build();
    db.collection_with_options(name, options)
}

/// How a read pages by `_id`: its row limit, the operator its cursor is compared by and the sort order; an edge read takes one document.
fn paged_as(
    page_limit: Option<usize>,
    edge: Option<CursorEdge>,
) -> (Option<usize>, &'static str, i32) {
    match edge {
        None => (page_limit, "$gt", 1),
        Some(CursorEdge::AtOrPastCursor) => (Some(1), "$gte", 1),
        Some(CursorEdge::Newest) => (Some(1), "$gte", -1),
    }
}

impl Source for MongoSource {
    /// Only the time of a count is limited: a collection is read without a description query.
    fn limit_statements(&mut self, limits: crate::tuning::StatementLimits) -> Result<()> {
        self.question_timeout_s = limits.question_timeout_s;
        Ok(())
    }

    fn query_scalar_within(
        &mut self,
        sql: &crate::sql::Statement,
        statement_timeout_s: u64,
    ) -> Result<Option<String>> {
        self.counted_within(sql, statement_timeout_s)
    }

    fn renew(&mut self, _ask: bool) -> bool {
        self.question_timeout_s = 0;
        self.started_as.clear();
        self.confirmed.clear();
        self.vetted.clear();
        true
    }

    fn replication_slot_exists(&mut self, _slot: &str) -> Result<bool> {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
            "replication slots are not supported for this source"
        )
    }

    fn introspect_for_chunking(
        &mut self,
        _qualified_table: TableName<'_>,
    ) -> Result<crate::source::TableIntrospection> {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
            "chunked mode is not supported for this source"
        )
    }

    fn refuse_unstreamable(&mut self, _table: TableName<'_>) -> Result<()> {
        Ok(())
    }

    fn sample_governor_pressure(&mut self) -> Option<u64> {
        None
    }

    fn types(&self) -> &'static dyn crate::types::EngineTypes {
        &MongoEngine
    }

    fn catalog(&mut self) -> &mut dyn Catalog {
        self
    }

    fn pin_incarnation(&mut self, collection: &str, incarnation: &str) {
        MongoSource::pin_incarnation(self, collection, incarnation);
    }

    fn key_sampler(&mut self) -> Option<&mut dyn KeySampler> {
        Some(self)
    }

    fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
        let session = &self.session;
        session.block_on(async {
            let status = session
                .client()
                .database(session.db())
                .run_command(doc! { "serverStatus": 1 })
                .await
                .ok()?;
            Some(harm_from_server_status(&status))
        })
    }

    fn export(&mut self, request: &ExportRequest<'_>, sink: &mut dyn BatchSink) -> Result<()> {
        let read = whole_collection(request.catalog_hint_query.unwrap_or(request.query))?;
        let coll_name = read.collection;
        let db = self.session.client().database(self.session.db());
        self.confirm_before_read(coll_name)?;
        let vetted = request.page_limit.and(self.vetted.get(coll_name).cloned());
        let (mappings, span) = self.flat_mappings(Some(read), request.column_overrides, vetted)?;
        request.tell(
            &|_| Ok(mappings.clone()),
            Some(crate::source::Finer::default()),
        )?;
        let schema = blob_schema(&mappings)?;
        sink.on_schema(schema.clone())?;

        let batch_rows = request.tuning.effective_batch_size(Some(&schema)).max(1);

        let (page_limit, past, order) = paged_as(request.page_limit, request.edge);
        let token = request.cursor.and_then(|c| c.last_cursor_value.as_deref());
        let after_id = token.map(decode_id_cursor).transpose()?;
        let limit_s = request.tuning.statement_timeout_s;
        match page_limit {
            Some(_) => self.vet_pages(coll_name, span, limit_s)?,
            None if read.typed => {}
            None => self.warn_if_heterogeneous_id(coll_name, span),
        }

        let whole_ids =
            page_limit.filter(|_| request.edge.is_none() && self.ids_may_repeat(coll_name));
        let pages = Pages {
            coll: opened(&db, coll_name, self.snapshot),
            name: coll_name,
            text: self.text,
            typed: read.typed,
            by: (past, order),
            upper: request.upper_bound.map(decode_id_cursor).transpose()?,
            limit_s,
            no_cursor_timeout: sets_no_cursor_timeout(
                self.no_cursor_timeout,
                self.started_as.get(coll_name),
            ),
        };
        let mut out = Documents {
            schema,
            most: batch_rows,
            held: Held::default(),
            total: 0,
            pace: AdaptiveBatchController::new(request.tuning, batch_rows),
            sink,
        };
        let last = match whole_ids {
            Some(page) => self.read_whole_ids(&pages, page, after_id, &mut out)?,
            None => {
                let all = pages.all(after_id.as_ref(), page_limit, &mut out);
                self.session.block_on(all)?
            }
        };
        out.emit()?;
        if let Some(id) = last.filter(|_| page_limit.is_some()) {
            out.sink.set_source_cursor(encode_id_cursor(&id)?);
        }
        let total = out.total;

        seeded!(
            "mongo-empty-read-after-drop",
            Ok(()),
            self.confirm_collection(coll_name)
        )?;

        log::info!(target: "rivet::source::mongo", "total: {total} documents (collection '{coll_name}')");
        Ok(())
    }

    /// The only scalar rivet asks a `mode: full` source is the reconcile row count.
    fn query_scalar(&mut self, sql: &crate::sql::Statement) -> Result<Option<String>> {
        self.counted_within(sql, self.question_timeout_s)
    }

    fn server_context(&mut self) -> Option<String> {
        let session = &self.session;
        let (version, current, available, uptime) = session.block_on(async {
            let db = session.client().database(session.db());
            let build = db.run_command(doc! { "buildInfo": 1 }).await.ok();
            let status = db.run_command(doc! { "serverStatus": 1 }).await.ok();
            let version = build
                .as_ref()
                .and_then(|d| d.get_str("version").ok().map(str::to_string));
            let current = status
                .as_ref()
                .and_then(|d| nested_i64(d, &["connections", "current"]));
            let available = status
                .as_ref()
                .and_then(|d| nested_i64(d, &["connections", "available"]));
            let uptime = status.as_ref().and_then(|d| nested_i64(d, &["uptime"]));
            (version, current, available, uptime)
        });
        Some(
            serde_json::json!({
                "engine": "mongodb",
                "version": version,
                "connections_current": current,
                "connections_available": available,
                "uptime_s": uptime,
            })
            .to_string(),
        )
    }
}

/// Pull the collection name out of the innermost `… FROM <ident>` of a SQL string.
fn last_from_identifier(sql: &str) -> Option<&str> {
    const MARKER: &str = "from ";
    let start = sql.to_ascii_lowercase().rfind(MARKER)? + MARKER.len();
    let ident = sql
        .get(start..)?
        .trim_start()
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
        .next()?;
    (!ident.is_empty()).then_some(ident)
}

/// Read a possibly-nested numeric field out of a `serverStatus` document, coercing Int32 / Int64 / Double to `i64`.
fn nested_i64(doc: &Document, path: &[&str]) -> Option<i64> {
    let (leaf, parents) = path.split_last()?;
    let mut cur = doc;
    for key in parents {
        cur = cur.get_document(key).ok()?;
    }
    match cur.get(leaf) {
        Some(Bson::Int64(v)) => Some(*v),
        Some(Bson::Int32(v)) => Some(i64::from(*v)),
        Some(Bson::Double(v)) => Some(whole_i64(*v)),
        _ => None,
    }
}

/// Pull the source-harm counters out of a `serverStatus` response.
fn harm_from_server_status(status: &Document) -> Vec<(String, i64)> {
    let probes: [(&str, &[&str]); 6] = [
        (
            "mongo_docs_scanned",
            &["metrics", "queryExecutor", "scannedObjects"],
        ),
        (
            "mongo_keys_scanned",
            &["metrics", "queryExecutor", "scanned"],
        ),
        ("mongo_docs_returned", &["metrics", "document", "returned"]),
        ("mongo_op_query", &["opcounters", "query"]),
        ("mongo_op_getmore", &["opcounters", "getmore"]),
        (
            "mongo_wt_cache_bytes_read",
            &["wiredTiger", "cache", "bytes read into cache"],
        ),
    ];
    probes
        .iter()
        .filter_map(|(name, path)| nested_i64(status, path).map(|v| ((*name).to_string(), v)))
        .collect()
}

impl MongoSession {
    /// Whether this login may run `serverStatus`, the command the harm metrics are read from; `None` when the server gave another answer.
    pub(crate) fn may_read_server_status(&self) -> Option<bool> {
        let db = self.client().database(self.db());
        let asked = self.block_on(async { db.run_command(doc! { "serverStatus": 1 }).await });
        match asked {
            Ok(_) => Some(true),
            Err(e) => not_allowed(&e).then_some(seeded!(
                "mongo-doctor-silent-without-server-status",
                true,
                false
            )),
        }
    }

    /// The connections the server can still take, from `serverStatus`; `None` when the account may not ask.
    pub(crate) fn available_connections(&self) -> Option<u32> {
        self.block_on(async {
            let status = self
                .client()
                .database("admin")
                .run_command(mongodb::bson::doc! { "serverStatus": 1 })
                .await
                .ok()?;
            let conns = status.get_document("connections").ok()?;
            let avail = conns
                .get_i32("available")
                .ok()
                .map(i64::from)
                .or_else(|| conns.get_i64("available").ok())?;
            u32::try_from(avail).ok()
        })
    }

    /// The server's own estimate of how many documents `collection` holds.
    pub(crate) fn estimated_count(&self, collection: &str) -> Option<i64> {
        self.block_on(async {
            let n = self
                .client()
                .database(self.db())
                .collection::<Document>(collection)
                .estimated_document_count()
                .await
                .ok()?;
            i64::try_from(n).ok()
        })
    }
}

#[cfg(test)]
mod fake_server;

#[cfg(test)]
mod tests {
    use crate::config::TlsConfig;
    use crate::error::ConnectCause;
    use crate::source::CursorEdge;
    use crate::source::mongo::document_text::DocumentText;
    use crate::source::mongo::errors::Mongo;
    use crate::source::mongo::{
        CLIENTS, Heartbeat, MongoSession, SharedClient, blob_mappings, blob_schema,
        cause_by_heartbeat, decode_id_cursor, default_server_selection_timeout, dial_cause,
        encode_id_cursor, fake_server, harm_from_server_status, id_bracket, id_to_string,
        id_types_collide, is_id_nan, is_tls_on, last_from_identifier, nested_i64, paged_as,
        refuse_a_missing_collection, sample_size, tls_to_mongo, uuid_of_listing,
    };
    use crate::types::{ColumnOverrides, RivetType};
    use mongodb::bson::{Bson, RawDocumentBuf, doc};
    use mongodb::options::ClientOptions;
    use std::sync::Arc;

    /// A sample grows with the ranges between its two limits.
    #[test]
    fn a_sample_grows_with_the_ranges_it_cuts() {
        let sizes = [1, 8, 12, 200, 512].map(sample_size);
        assert_eq!(sizes, [2000, 2000, 3000, 50_000, 50_000]);
    }

    /// Two sessions of one server share its client, another server has its own, and a client nobody holds leaves the list.
    #[test]
    fn a_client_is_shared_while_a_session_holds_it() {
        let open =
            |port: u16| SharedClient::of(&format!("mongodb://127.0.0.1:{port}/db"), None).unwrap();
        let listed = |port: u16| {
            let url = format!("mongodb://127.0.0.1:{port}/db");
            let clients = CLIENTS.lock().unwrap();
            clients
                .iter()
                .filter(|(s, _)| s.url == url.as_str())
                .count()
        };
        let first = open(1);
        assert!(Arc::ptr_eq(&first, &open(1)));
        assert!(!Arc::ptr_eq(&first, &open(2)));
        drop(first);
        let _other = open(3);
        assert_eq!([listed(1), listed(2), listed(3)], [0, 0, 1]);
    }

    /// A server counter is read from every number type, a double by its whole part.
    #[test]
    fn a_status_counter_is_read_from_every_number_type() {
        let status =
            mongodb::bson::doc! { "c": { "long": 5_i64, "int": 4, "double": 3.9, "text": "2" } };
        let read = ["long", "int", "double", "text"].map(|k| nested_i64(&status, &["c", k]));
        assert_eq!(read, [Some(5), Some(4), Some(3), None]);
    }

    /// A connection closed before its first answer is a failed handshake under TLS alone and no answer without it; a refused one is told by its kind.
    #[test]
    fn a_failed_heartbeat_is_a_handshake_only_under_tls() {
        use ConnectCause::{NoAnswer, Other, PortClosed, TlsFailed};
        use std::io::ErrorKind::{
            BrokenPipe, ConnectionAborted, ConnectionRefused, ConnectionReset, InvalidData,
            UnexpectedEof,
        };
        let told = |tls: Option<&TlsConfig>, kind: std::io::ErrorKind| {
            let cause = mongodb::error::Error::from(std::io::Error::from(kind));
            cause_by_heartbeat(
                "mongodb://127.0.0.1:1/db?serverSelectionTimeoutMS=300",
                is_tls_on(tls),
                &cause,
            )
        };
        let on = TlsConfig::default();
        assert_eq!(told(Some(&on), UnexpectedEof), TlsFailed);
        assert_eq!(told(Some(&on), InvalidData), TlsFailed);
        assert_eq!(told(None, InvalidData), Other);
        assert_eq!(told(None, UnexpectedEof), NoAnswer);
        for tls in [None, Some(&on)] {
            for cut in [ConnectionReset, ConnectionAborted, BrokenPipe] {
                assert_eq!(told(tls, cut), NoAnswer, "{cut:?}");
            }
            assert_eq!(told(tls, ConnectionRefused), PortClosed);
        }
    }

    /// A server that keeps silent or only hangs up gave no answer; one that answered and does not fit the URL did.
    #[test]
    fn a_server_that_says_nothing_gave_no_answer() {
        let said = |url: &str| {
            let err = MongoSession::connect(url, None).err().expect("no session");
            crate::error::assert_coded(&err, crate::error::ConnectFailed::source_code().id, 2);
            format!("{err:#}")
        };
        let silent = crate::test_stub::bind();
        let port = silent.local_addr().unwrap().port();
        let url = format!("mongodb://127.0.0.1:{port}/db?serverSelectionTimeoutMS=500");
        let no_answer = format!("no answer from 127.0.0.1:{port}");
        assert!(said(&url).contains(&no_answer));
        std::thread::spawn(move || while silent.accept().is_ok() {});
        assert!(said(&url).contains(&no_answer));
        let fake = fake_server::FakeMongo::serving(&[1; 16], Vec::new());
        let url = fake.url("db").replace("TimeoutMS=5000", "TimeoutMS=500");
        let answered = said(&format!("{url}&replicaSet=other"));
        assert!(!answered.contains("no answer from"), "{answered}");
    }

    /// The server's code 18 refuses the login and another code does not; a seed list no resolver knows is an unknown host.
    #[test]
    fn a_refused_command_or_lookup_names_its_cause() {
        let cause = |e: mongodb::error::Error| {
            let met = Err::<(), _>(e).mongo();
            let url = "mongodb://127.0.0.1:1/db?serverSelectionTimeoutMS=300";
            dial_cause(url, false, &Heartbeat::Answered, &met.unwrap_err())
        };
        let refused = |code: i32| {
            let said = serde_json::json!({ "code": code, "errmsg": "no" });
            let refusal = serde_json::from_value(said).unwrap();
            mongodb::error::Error::from(mongodb::error::ErrorKind::Command(refusal))
        };
        assert_eq!(cause(refused(18)), ConnectCause::LoginRefused);
        assert_eq!(cause(refused(13)), ConnectCause::Other);
        let rt = tokio::runtime::Runtime::new().unwrap();
        let unknown = ClientOptions::parse("mongodb+srv://nosuch.host.invalid/db");
        let unknown = rt.block_on(async { unknown.await }).unwrap_err();
        assert_eq!(cause(unknown), ConnectCause::HostUnknown);
    }

    /// A URL the driver cannot parse is refused before any server is asked, so nothing says a server gave no answer.
    #[test]
    fn a_url_the_driver_refuses_is_not_a_silent_server() {
        let url = "mongodb://127.0.0.1:1/db?serverSelectionTimeoutMS=300&maxPoolSize=x";
        let err = MongoSession::connect(url, None).err().expect("no session");
        let said = format!("{err:#}");
        assert!(said.contains("maxpoolsize"), "{said}");
        assert!(!said.contains("no answer from"), "{said}");
    }

    /// A page starts after its cursor; an edge read takes one document, at the cursor or the newest.
    #[test]
    fn an_edge_read_takes_one_document_and_the_newest_comes_first() {
        assert_eq!(paged_as(Some(500), None), (Some(500), "$gt", 1));
        assert_eq!(paged_as(None, None), (None, "$gt", 1));
        let at = paged_as(Some(500), Some(CursorEdge::AtOrPastCursor));
        assert_eq!(at, (Some(1), "$gte", 1));
        let newest = paged_as(None, Some(CursorEdge::Newest));
        assert_eq!(newest, (Some(1), "$gte", -1));
    }

    /// The driver, which parses the URL itself, reads a portless bracketed host and a percent-encoded database.
    #[test]
    fn the_driver_reads_a_portless_bracketed_host_and_an_encoded_database() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let read = rt
            .block_on(async { ClientOptions::parse("mongodb://u:p@[::1]/sales%5Fdb").await })
            .unwrap();
        assert_eq!(read.default_database.as_deref(), Some("sales_db"));
        assert_eq!(read.hosts[0].to_string(), "::1:27017");
    }

    #[test]
    fn server_selection_defaults_to_ten_seconds_but_the_url_wins() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let sel = |url: &str| {
            let mut o = rt
                .block_on(async { ClientOptions::parse(url).await })
                .unwrap();
            default_server_selection_timeout(&mut o);
            o.server_selection_timeout
        };
        assert_eq!(
            sel("mongodb://h/db"),
            Some(std::time::Duration::from_secs(10))
        );
        assert_eq!(
            sel("mongodb://h/db?serverSelectionTimeoutMS=45000"),
            Some(std::time::Duration::from_secs(45))
        );
    }

    #[test]
    fn only_a_collection_the_database_does_not_list_is_refused() {
        let refusal = refuse_a_missing_collection("rivet", "orderz", Some(&[]), None)
            .expect_err("an empty listing for the exact name means the collection is missing");
        assert_eq!(
            crate::error::error_code(&refusal),
            Some("RIVET_SOURCE_COLLECTION_NOT_FOUND")
        );
        assert!(
            format!("{refusal:#}").contains("`rivet.orderz` does not exist"),
            "{refusal:#}"
        );
        assert!(refuse_a_missing_collection("rivet", "orders", Some(&[vec![1]]), None).is_ok());
        assert!(
            refuse_a_missing_collection("rivet", "orders", None, None).is_ok(),
            "a role without listCollections is not evidence of absence"
        );
    }

    #[test]
    fn a_listing_row_carries_its_uuid_and_a_view_has_none() {
        use mongodb::bson::{Binary, spec::BinarySubtype};
        let uuid = Binary {
            subtype: BinarySubtype::Uuid,
            bytes: vec![7, 8, 9],
        };
        assert_eq!(
            uuid_of_listing(&doc! { "name": "t", "info": { "uuid": uuid } }),
            vec![7, 8, 9]
        );
        assert_eq!(
            uuid_of_listing(&doc! { "name": "v", "info": { "readOnly": true } }),
            Vec::<u8>::new(),
            "a view lists no uuid"
        );
        assert_eq!(uuid_of_listing(&doc! { "name": "t" }), Vec::<u8>::new());
    }

    #[test]
    fn a_collection_gone_or_replaced_since_the_run_started_is_refused_by_code() {
        let started: &[u8] = &[1, 2];
        let dropped = refuse_a_missing_collection("rivet", "orders", Some(&[]), Some(started))
            .expect_err("a collection the run started on, now unlisted, was dropped");
        assert_eq!(
            crate::error::error_code(&dropped),
            Some("RIVET_SOURCE_COLLECTION_NOT_FOUND")
        );
        assert!(
            format!("{dropped:#}").contains("`rivet.orders` was dropped while the run read it"),
            "{dropped:#}"
        );
        let replaced =
            refuse_a_missing_collection("rivet", "orders", Some(&[vec![3, 4]]), Some(started))
                .expect_err("another UUID under the same name is another collection");
        assert_eq!(
            crate::error::error_code(&replaced),
            Some("RIVET_SOURCE_COLLECTION_NOT_FOUND")
        );
        assert!(
            format!("{replaced:#}")
                .contains("`rivet.orders` was dropped and created again while the run read it"),
            "{replaced:#}"
        );
        assert!(
            refuse_a_missing_collection("rivet", "orders", Some(&[vec![1, 2]]), Some(started))
                .is_ok(),
            "the same UUID is the same collection"
        );
        assert!(
            refuse_a_missing_collection("rivet", "orders", None, Some(started)).is_ok(),
            "a listing that was not allowed refuses nothing, started or not"
        );
        assert!(
            refuse_a_missing_collection("rivet", "v", Some(&[vec![]]), Some(&[])).is_ok(),
            "a view has no UUID and is the same view"
        );
    }
    use mongodb::bson::oid::ObjectId;

    #[test]
    fn nan_id_detected_for_double_and_decimal128() {
        use mongodb::bson::Decimal128;
        assert!(is_id_nan(&Bson::Double(f64::NAN)));
        let dec_nan: Decimal128 = "NaN".parse().expect("bson parses NumberDecimal NaN");
        assert!(
            is_id_nan(&Bson::Decimal128(dec_nan)),
            "a Decimal128 NaN _id must be caught, not silently keyset-dropped"
        );
        assert!(!is_id_nan(&Bson::Double(1.5)));
        assert!(!is_id_nan(&Bson::Int64(1001)));
        let dec_finite: Decimal128 = "1234.5".parse().unwrap();
        assert!(!is_id_nan(&Bson::Decimal128(dec_finite)));
    }

    #[test]
    fn id_bracket_map_matches_the_server_sort_bands() {
        use mongodb::bson::spec::BinarySubtype;
        use mongodb::bson::{Binary, DateTime, Decimal128, Regex, Timestamp, doc};
        let b = |v: &Bson| id_bracket(v);

        assert_eq!(b(&Bson::Int32(1)), Some(0));
        assert_eq!(b(&Bson::Int64(1)), Some(0));
        assert_eq!(b(&Bson::Double(1.0)), Some(0));
        assert_eq!(
            b(&Bson::Decimal128("1".parse::<Decimal128>().unwrap())),
            Some(0)
        );
        assert_eq!(b(&Bson::Null), Some(1));
        assert_eq!(b(&Bson::String("s".into())), Some(2));
        assert_eq!(b(&Bson::Document(doc! {"k": 1})), Some(3));
        assert_eq!(b(&Bson::Array(vec![Bson::Int32(1)])), Some(4));
        assert_eq!(
            b(&Bson::Binary(Binary {
                subtype: BinarySubtype::Generic,
                bytes: vec![1],
            })),
            Some(5)
        );
        assert_eq!(
            b(&Bson::ObjectId(mongodb::bson::oid::ObjectId::new())),
            Some(6)
        );
        assert_eq!(b(&Bson::Boolean(true)), Some(7));
        assert_eq!(b(&Bson::DateTime(DateTime::from_millis(0))), Some(8));
        assert_eq!(
            b(&Bson::Timestamp(Timestamp {
                time: 0,
                increment: 0
            })),
            Some(9)
        );
        assert_eq!(
            b(&Bson::RegularExpression(Regex {
                pattern: "a".into(),
                options: String::new(),
            })),
            Some(10)
        );
        assert_eq!(b(&Bson::MaxKey), None);

        assert!(!id_types_collide(&Bson::Int32(1), &Bson::Double(2.0)));
        assert!(id_types_collide(
            &Bson::Int64(2000),
            &Bson::String("id-1".into())
        ));
        assert!(id_types_collide(&Bson::Null, &Bson::Document(doc! {})));
        assert!(id_types_collide(&Bson::MaxKey, &Bson::MaxKey));
    }

    #[test]
    fn id_string_covers_common_key_types() {
        let oid = ObjectId::parse_str("64b8f0000000000000000000").unwrap();
        assert_eq!(
            id_to_string(Some(&Bson::ObjectId(oid))),
            "64b8f0000000000000000000"
        );
        assert_eq!(id_to_string(Some(&Bson::String("abc".to_string()))), "abc");
        assert_eq!(id_to_string(Some(&Bson::Int64(42))), "42");
        assert_eq!(id_to_string(Some(&Bson::Int32(7))), "7");
        assert_eq!(id_to_string(None), "");
    }

    #[test]
    fn heterogeneous_id_detection_is_bracket_based() {
        let int1001 = Bson::Int32(1001);
        let str1001 = Bson::String("1001".to_string());
        let oid = Bson::ObjectId(ObjectId::parse_str("64b8f0000000000000000000").unwrap());
        assert!(id_types_collide(&int1001, &str1001));
        assert!(id_types_collide(&oid, &str1001));
        assert!(!id_types_collide(&int1001, &Bson::Int32(2002)));
        assert!(!id_types_collide(&int1001, &Bson::Int64(9_000_000_000)));
        assert!(!id_types_collide(&oid, &oid));
        assert!(!id_types_collide(
            &str1001,
            &Bson::String("abc".to_string())
        ));
    }

    #[test]
    fn roast_tls_config_is_honored_not_ignored() {
        use crate::config::{TlsConfig, TlsMode};
        use mongodb::options::Tls;
        let cfg = |mode, ca: Option<&str>| TlsConfig {
            mode,
            ca_file: ca.map(String::from),
            accept_invalid_certs: false,
            accept_invalid_hostnames: false,
        };
        match tls_to_mongo(&cfg(TlsMode::VerifyFull, Some("/ca.pem"))) {
            Tls::Enabled(o) => {
                assert_eq!(
                    o.ca_file_path.as_deref(),
                    Some(std::path::Path::new("/ca.pem"))
                );
                assert_eq!(o.allow_invalid_certificates, Some(false));
            }
            Tls::Disabled => panic!("verify-full must ENABLE tls, not ignore it"),
        }
        match tls_to_mongo(&cfg(TlsMode::Require, None)) {
            Tls::Enabled(o) => assert_eq!(o.allow_invalid_certificates, Some(true)),
            Tls::Disabled => panic!("require must enable tls"),
        }
        assert!(matches!(
            tls_to_mongo(&cfg(TlsMode::Disable, None)),
            Tls::Disabled
        ));
    }

    #[test]
    fn roast_non_ascii_cursor_token_is_a_clean_error_not_a_panic() {
        assert!(decode_id_cursor("€€").is_err());
    }

    #[test]
    fn id_cursor_token_roundtrips_every_bson_type_losslessly() {
        let oid = Bson::ObjectId(ObjectId::parse_str("64b8f0000000000000000000").unwrap());
        for id in [
            oid.clone(),
            Bson::Int32(1001),
            Bson::Int64(9_000_000_000),
            Bson::String("1001".to_string()),
            Bson::String("sku-00042".to_string()),
        ] {
            let token = encode_id_cursor(&id).unwrap();
            assert_eq!(
                decode_id_cursor(&token).unwrap(),
                id,
                "typed cursor round-trip lost the type for {id:?}"
            );
        }
        assert_ne!(
            encode_id_cursor(&Bson::Int32(1001)).unwrap(),
            encode_id_cursor(&Bson::String("1001".to_string())).unwrap()
        );
        assert_eq!(decode_id_cursor("64b8f0000000000000000000").unwrap(), oid);
    }

    #[test]
    fn document_renders_relaxed_and_canonical() {
        let d = doc! {
            "a": 1i32,
            "b": "x",
            "big": 9_223_372_036_854_775_807i64,
            "nested": doc! { "d": true },
        };
        let raw = RawDocumentBuf::from_document(&d).unwrap();
        let relaxed = DocumentText::default().render(&raw).unwrap();
        assert!(relaxed.contains("\"a\":1"), "got: {relaxed}");
        assert!(relaxed.contains("\"b\":\"x\""), "got: {relaxed}");
        assert!(
            relaxed.contains("\"nested\":{\"d\":true}"),
            "got: {relaxed}"
        );
        assert!(
            relaxed.contains("\"big\":9223372036854775807"),
            "int64 is a bare number in relaxed: {relaxed}"
        );
        let canonical = DocumentText {
            canonical: true,
            verify: false,
        };
        let canonical = canonical.render(&raw).unwrap();
        assert!(
            canonical.contains("\"$numberLong\":\"9223372036854775807\""),
            "int64 is type-tagged in canonical: {canonical}"
        );
    }

    #[test]
    fn blob_schema_is_two_columns_id_and_document_json() {
        let schema =
            blob_schema(&blob_mappings(&ColumnOverrides::default(), false).unwrap()).unwrap();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["_id", "document"]);
        let doc_field = schema.field_with_name("document").unwrap();
        assert_eq!(
            doc_field.metadata().get("ARROW:extension:name"),
            Some(&"arrow.json".to_string()),
            "document column must carry the arrow.json extension type"
        );
    }

    #[test]
    fn a_columns_override_on_the_blob_columns_is_refused_or_read_never_ignored() {
        let one = |c: &str, t: RivetType| ColumnOverrides::from([(c.to_string(), t)]);
        for (c, t) in [("_id", RivetType::Int64), ("document", RivetType::Int64)] {
            let err = blob_mappings(&one(c, t), false).unwrap_err();
            assert_eq!(
                crate::error::code_of(&err).map(|c| c.id),
                Some(crate::error::codes::SOURCE_OVERRIDE_WIRE_MISMATCH.id),
                "{c}"
            );
        }
        let doc = blob_schema(&blob_mappings(&one("document", RivetType::String), false).unwrap())
            .unwrap();
        assert!(
            doc.field_with_name("document")
                .unwrap()
                .metadata()
                .get("ARROW:extension:name")
                .is_none()
        );
    }

    #[test]
    fn harm_counters_extracted_from_server_status() {
        let status = doc! {
            "metrics": {
                "queryExecutor": { "scanned": 10i64, "scannedObjects": 500i64 },
                "document": { "returned": 480i64 },
            },
            "opcounters": { "query": 7i32, "getmore": 12i32 },
            "wiredTiger": { "cache": { "bytes read into cache": 1_048_576i64 } },
        };
        let harm: std::collections::HashMap<String, i64> =
            harm_from_server_status(&status).into_iter().collect();
        assert_eq!(harm.get("mongo_docs_scanned"), Some(&500));
        assert_eq!(harm.get("mongo_keys_scanned"), Some(&10));
        assert_eq!(harm.get("mongo_docs_returned"), Some(&480));
        assert_eq!(harm.get("mongo_op_query"), Some(&7));
        assert_eq!(harm.get("mongo_op_getmore"), Some(&12));
        assert_eq!(harm.get("mongo_wt_cache_bytes_read"), Some(&1_048_576));
    }

    #[test]
    fn reconcile_count_query_names_the_collection() {
        assert_eq!(
            last_from_identifier("SELECT COUNT(*) FROM (SELECT * FROM orders) AS _rivet_reconcile"),
            Some("orders")
        );
        assert_eq!(
            last_from_identifier("select count(*) from (select * from shop_events) as _r"),
            Some("shop_events")
        );
        assert_eq!(last_from_identifier("SELECT 1"), None);
    }

    #[test]
    fn harm_skips_missing_sections_gracefully() {
        let status = doc! { "opcounters": { "query": 3i64 } };
        let harm: std::collections::HashMap<String, i64> =
            harm_from_server_status(&status).into_iter().collect();
        assert_eq!(harm.get("mongo_op_query"), Some(&3));
        assert!(!harm.contains_key("mongo_wt_cache_bytes_read"));
        assert!(!harm.contains_key("mongo_docs_scanned"));
    }
}

/// The `no_cursor_timeout` flag applies only when configured and the read is not of an empty-pipeline view.
fn sets_no_cursor_timeout(configured: bool, started_as: Option<&Vec<u8>>) -> bool {
    configured
        && seeded!(
            "mongo-view-read-sets-no-cursor-timeout",
            true,
            !started_as.is_some_and(Vec::is_empty)
        )
}

#[cfg(test)]
mod error_code_tests {
    use crate::source::mongo::{decode_id_cursor, seekable_id_span};
    use mongodb::bson::Bson;

    /// A NaN or two-bracket `_id` span is a refusal (exit 5).
    #[test]
    fn an_unseekable_id_span_and_an_undecodable_cursor_token_are_refused_by_code() {
        let (nan, one, text) = (
            Bson::Double(f64::NAN),
            Bson::Int32(1),
            Bson::String("1".into()),
        );
        let err = seekable_id_span("c", &nan, &one).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_KEYSET_KEY_UNORDERED", 5);
        let err = seekable_id_span("c", &one, &text).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_KEYSET_KEY_UNORDERED", 5);
        assert!(seekable_id_span("c", &one, &Bson::Int64(2)).is_ok());
        for token in ["€€", "abc", "zz"] {
            let err = decode_id_cursor(token).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_STATE_CURSOR_INCOMPARABLE", 5);
        }
    }
}

#[cfg(test)]
mod collection_identity_tests {
    use crate::config::TlsConfig;
    use crate::error::Result;
    use crate::source::batch_controller::AdaptiveBatchController;
    use crate::source::batch_controller::Held;
    use crate::source::catalog::Catalog as _;
    use crate::source::mongo::document_text::Row;
    use crate::source::mongo::fake_server::FakeMongo;
    use crate::source::mongo::id_types::CollectionRead;
    use crate::source::mongo::{
        Documents, FIRST_BATCH_DOCS, MongoSession, MongoSource, default_pool_ceiling,
        encode_id_cursor, list_collection_uuids,
    };
    use crate::source::{BatchSink, ExportRequest, KeySampler, Source};
    use crate::sql::TableName;
    use crate::tuning::SourceTuning;
    use crate::types::{ColumnOverrides, TypeMapping};
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use arrow::record_batch::RecordBatch;
    use mongodb::bson::{Bson, Document, doc};
    use mongodb::options::ClientOptions;
    use std::sync::Arc;

    const FIRST: [u8; 16] = [1; 16];
    const SECOND: [u8; 16] = [2; 16];

    #[derive(Default)]
    struct Rows {
        rows: usize,
        batches: Vec<usize>,
        last: Option<RecordBatch>,
    }

    impl BatchSink for Rows {
        fn set_source_cursor(&mut self, _token: String) {}

        fn note_nulled(&mut self, _column: &str, _n: u64) {}

        fn on_schema(&mut self, _schema: SchemaRef) -> Result<()> {
            Ok(())
        }
        fn on_batch(&mut self, batch: &RecordBatch) -> Result<()> {
            self.rows += batch.num_rows();
            self.batches.push(batch.num_rows());
            self.last = Some(batch.clone());
            Ok(())
        }
    }

    /// The batches made of documents whose texts are `lens` bytes, at most `most` in one, and the documents counted.
    fn batches_of(most: usize, lens: &[usize]) -> (Vec<usize>, usize) {
        paced_batches_of(0, most, lens)
    }

    /// [`batches_of`] with a pause of `throttle_ms` for each `most` documents.
    fn paced_batches_of(throttle_ms: u64, most: usize, lens: &[usize]) -> (Vec<usize>, usize) {
        let mut tuning = SourceTuning::from_config(None);
        tuning.throttle_ms = throttle_ms;
        let field = |name| Field::new(name, DataType::Utf8, false);
        let mut rows = Rows::default();
        let mut out = Documents {
            schema: Arc::new(Schema::new(vec![field("_id"), field("document")])),
            most,
            held: Held::default(),
            total: 0,
            pace: AdaptiveBatchController::new(&tuning, most),
            sink: &mut rows,
        };
        for len in lens {
            let row = Row {
                id: "i".into(),
                id_type: None,
                document: "x".repeat(*len),
            };
            out.take(row).unwrap();
        }
        out.emit().unwrap();
        let total = out.total;
        (rows.batches, total)
    }

    #[test]
    fn documents_are_a_batch_at_the_row_count_or_at_one_megabyte() {
        const MB: usize = 1024 * 1024;
        assert_eq!(batches_of(2, &[1, 1, 1, 1, 1]), (vec![2, 2, 1], 5));
        assert_eq!(batches_of(2, &[1, 1]), (vec![2], 2), "no empty last batch");
        assert_eq!(batches_of(9, &[MB - 2, 0, 1]), (vec![2, 1], 3), "ids count");
        assert_eq!(batches_of(9, &[MB, MB, 1]), (vec![1, 1, 1], 3));
        assert_eq!(batches_of(9, &[]), (vec![], 0));
    }

    /// `throttle_ms` pauses an unpaged read for each batch, in proportion to its documents.
    #[test]
    fn a_batch_of_documents_is_followed_by_its_pause() {
        let started = std::time::Instant::now();
        assert_eq!(paced_batches_of(60, 2, &[1, 1, 1]), (vec![2, 1], 3));
        let took = started.elapsed();
        assert!(took >= std::time::Duration::from_millis(90), "{took:?}");

        let fake = FakeMongo::serving(&FIRST, documents(4));
        let mut tuning = SourceTuning::from_config(None);
        (tuning.throttle_ms, tuning.batch_size) = (60, 2);
        tuning.batch_size_memory_mb = None;
        let started = std::time::Instant::now();
        let (outcome, rows) = read_tuned(&mut source(&fake), None, &tuning);
        outcome.expect("a paced read ends as any other");
        assert_eq!(rows, 4);
        let took = started.elapsed();
        assert!(took >= std::time::Duration::from_millis(120), "{took:?}");
    }

    fn documents(n: i32) -> Vec<Document> {
        (0..n).map(|i| doc! { "_id": i, "v": i }).collect()
    }

    fn source(fake: &FakeMongo) -> MongoSource {
        MongoSource::connect(&fake.url("shop"), None, None).expect("connect to the fake server")
    }

    fn read(source: &mut MongoSource, page_limit: Option<usize>) -> (Result<()>, usize) {
        read_tuned(source, page_limit, &SourceTuning::from_config(None))
    }

    /// [`read`] under `tuning`.
    fn read_tuned(
        source: &mut MongoSource,
        page_limit: Option<usize>,
        tuning: &SourceTuning,
    ) -> (Result<()>, usize) {
        let overrides = ColumnOverrides::default();
        let whole = crate::sql::Statement::in_test("SELECT * FROM t");
        let mut request = ExportRequest::unwrapped(&whole, tuning, &overrides);
        request.page_limit = page_limit;
        let mut sink = Rows::default();
        let outcome = source.export(&request, &mut sink);
        (outcome, sink.rows)
    }

    fn code(outcome: Result<()>) -> Option<&'static str> {
        crate::error::error_code(&outcome.expect_err("the read is refused"))
    }

    /// A server whose first find answers an integer id and every later one a text id.
    fn mixed() -> FakeMongo {
        let mixed = FakeMongo::serving(&FIRST, documents(1));
        mixed.shelf.lock().unwrap().on_find = Some(Box::new(|shelf, _| {
            shelf.docs = vec![if shelf.finds == 1 {
                doc! { "_id": 1 }
            } else {
                doc! { "_id": "one" }
            }];
        }));
        mixed
    }

    /// A read asked for the type of each `_id` delivers it between the `_id` and the document, described so that a key takes it, and warns of no mix.
    #[test]
    fn a_read_with_the_type_of_each_id_delivers_it() {
        let typed_sql =
            &crate::sql::Statement::in_test("SELECT _id, _id_type, document FROM typed_ids");
        crate::test_stub::warn_log::install_warn_capture();
        let fake = FakeMongo::serving(&FIRST, Vec::new());
        fake.shelf.lock().unwrap().on_find = Some(Box::new(|shelf, find| {
            shelf.docs = match find.get_document("sort").and_then(|s| s.get_i32("_id")) {
                Ok(1) => vec![doc! { "_id": 1 }],
                Ok(_) => vec![doc! { "_id": "1" }],
                Err(_) => vec![doc! { "_id": 1 }, doc! { "_id": "1" }],
            };
        }));
        let (tuning, overrides) = (SourceTuning::from_config(None), ColumnOverrides::default());
        let mut mongo = source(&fake);
        let told = mongo.type_mappings(typed_sql, &overrides).unwrap();
        let named: Vec<_> = told.iter().map(TypeMapping::name_and_native).collect();
        let typed = [("_id", "mixed"), ("_id_type", "type of _id")];
        assert_eq!(named, [typed[0], typed[1], ("document", "document")]);
        mongo.refuse_read(typed_sql, None).unwrap();
        let mut sink = Rows::default();
        let base = &crate::sql::Statement::in_test("SELECT 1");
        let wrapped = ExportRequest::wrapped(base, typed_sql, &tuning, &overrides);
        mongo.export(&wrapped, &mut sink).unwrap();
        let batch = sink.last.unwrap();
        let schema = batch.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["_id", "_id_type", "document"]);
        let cells = |col: usize| {
            let col = batch.column(col).as_any().downcast_ref::<StringArray>();
            let cells = col.unwrap().iter().map(|cell| cell.unwrap().to_string());
            cells.collect::<Vec<_>>()
        };
        assert_eq!(cells(0), ["1", "1"]);
        assert_eq!(cells(1), ["number", "string"]);
        assert!(
            crate::test_stub::warn_log::captured_warnings_mentioning(
                "collection 'typed_ids' has heterogeneous `_id` types"
            )
            .is_empty()
        );
    }

    /// Pages over ids of two types are refused.
    #[test]
    fn pages_over_mixed_ids_are_refused() {
        assert_eq!(
            code(read(&mut source(&mixed()), Some(3)).0),
            Some("RIVET_SOURCE_KEYSET_KEY_UNORDERED")
        );
    }

    #[test]
    fn a_collection_whose_first_and_last_id_differ_in_type_is_warned_and_a_uniform_one_is_not() {
        crate::test_stub::warn_log::install_warn_capture();
        let warned = |collection: &str| {
            !crate::test_stub::warn_log::captured_warnings_mentioning(&format!(
                "collection '{collection}' has heterogeneous `_id` types"
            ))
            .is_empty()
        };
        source(&mixed()).warn_if_heterogeneous_id("mixed_ids", None);
        assert!(warned("mixed_ids"));
        source(&FakeMongo::serving(&FIRST, documents(3)))
            .warn_if_heterogeneous_id("uniform_ids", None);
        assert!(!warned("uniform_ids"));
    }

    /// A read asks the two ends of the ids once, for their label and the warning or the guard of the pages' order: a later page does not ask, an export after a renewal does. Only a whole read takes large batches.
    #[test]
    fn a_read_asks_the_two_ends_of_the_ids_once_however_many_pages() {
        for (page, batch) in [(None, Some(FIRST_BATCH_DOCS)), (Some(3), None)] {
            let fake = FakeMongo::serving(&FIRST, documents(3));
            let sizes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let seen = sizes.clone();
            fake.shelf.lock().unwrap().on_find = Some(Box::new(move |_, command| {
                let size = command.get("batchSize").and_then(Bson::as_i32);
                seen.lock().unwrap().push(size);
            }));
            let mut mongo = source(&fake);
            let mut asked = Vec::new();
            for step in 0..3 {
                if step == 2 {
                    assert!(mongo.renew(false));
                }
                let (outcome, rows) = read(&mut mongo, page);
                outcome.unwrap();
                assert_eq!(rows, 3);
                let mut sizes = sizes.lock().unwrap();
                assert_eq!(
                    sizes.last().copied().flatten(),
                    batch.map(|n| i32::try_from(n).unwrap())
                );
                asked.push(sizes.len());
                sizes.clear();
            }
            let later = if page.is_some() { 1 } else { 3 };
            assert_eq!(asked, [3, later, 3], "page {page:?}");
        }
    }

    /// A count is the server's, slots and chunking are refused by code, and no foreign pressure is sampled.
    #[test]
    fn a_mongo_source_counts_on_the_server_and_refuses_slots_and_chunking() {
        let fake = FakeMongo::serving(&FIRST, documents(5));
        let mut mongo = source(&fake);
        assert_eq!(
            mongo
                .query_scalar_within(&crate::sql::Statement::in_test("SELECT count(*) FROM t"), 1)
                .unwrap(),
            Some("5".to_string())
        );
        let unsupported = "RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED";
        for err in [
            mongo.replication_slot_exists("s").map(|_| ()).unwrap_err(),
            mongo
                .introspect_for_chunking(TableName::written("t"))
                .map(|_| ())
                .unwrap_err(),
        ] {
            assert_eq!(crate::error::error_code(&err), Some(unsupported), "{err:#}");
        }
        assert_eq!(mongo.sample_governor_pressure(), None);
    }

    #[test]
    fn a_collection_that_stays_the_same_is_read_whole() {
        let fake = FakeMongo::serving(&FIRST, documents(5));
        let (outcome, rows) = read(&mut source(&fake), None);
        outcome.expect("an unchanged collection reads");
        assert_eq!(rows, 5);
    }

    /// The real driver reads a reply the server cut off half-way: the read fails as a lost connection worth another attempt.
    #[test]
    fn a_reply_cut_half_way_is_a_lost_connection_worth_a_reconnect() {
        let fake = FakeMongo::serving(&FIRST, documents(5));
        fake.shelf.lock().unwrap().cut_find = true;
        let (outcome, rows) = read(&mut source(&fake), None);
        let class =
            crate::error::retry::classify_error(&outcome.expect_err("a cut reply fails the read"));
        assert!(class.is_transient() && class.needs_reconnect(), "{class:?}");
        assert_eq!(rows, 0);
    }

    #[test]
    fn a_missing_collection_is_refused_before_any_read() {
        let fake = FakeMongo::serving(&FIRST, documents(5));
        fake.shelf.lock().unwrap().uuid = None;
        let (outcome, rows) = read(&mut source(&fake), None);
        assert_eq!(code(outcome), Some("RIVET_SOURCE_COLLECTION_NOT_FOUND"));
        assert_eq!((rows, fake.shelf.lock().unwrap().finds), (0, 0));
    }

    #[test]
    fn a_collection_created_again_under_a_read_is_refused_though_the_read_returned_documents() {
        let fake = FakeMongo::serving(&FIRST, documents(5));
        fake.shelf.lock().unwrap().on_find = Some(Box::new(|shelf, _| {
            shelf.uuid = Some(SECOND.to_vec());
        }));
        let (outcome, rows) = read(&mut source(&fake), None);
        assert_eq!(code(outcome), Some("RIVET_SOURCE_COLLECTION_NOT_FOUND"));
        assert_eq!(rows, 5);
    }

    #[test]
    fn a_collection_dropped_under_a_read_that_returned_documents_is_refused() {
        let fake = FakeMongo::serving(&FIRST, documents(5));
        fake.shelf.lock().unwrap().on_find = Some(Box::new(|shelf, _| shelf.uuid = None));
        let (outcome, rows) = read(&mut source(&fake), None);
        assert_eq!(code(outcome), Some("RIVET_SOURCE_COLLECTION_NOT_FOUND"));
        assert_eq!(rows, 5);
    }

    #[test]
    fn a_collection_created_again_between_two_pages_is_refused_by_the_second_page_listing() {
        let fake = FakeMongo::serving(&FIRST, documents(3));
        let mut keyset = source(&fake);
        let (first, _) = read(&mut keyset, None);
        first.expect("the first read pins the collection");
        fake.shelf.lock().unwrap().uuid = Some(SECOND.to_vec());
        let (second, _) = read(&mut keyset, None);
        assert_eq!(code(second), Some("RIVET_SOURCE_COLLECTION_NOT_FOUND"));
    }

    #[test]
    fn a_page_lists_the_collection_once_and_the_first_page_lists_it_twice() {
        let fake = FakeMongo::serving(&FIRST, documents(3));
        let mut keyset = source(&fake);
        read(&mut keyset, None).0.expect("page 1");
        assert_eq!(fake.shelf.lock().unwrap().listed, 2);
        read(&mut keyset, None).0.expect("page 2");
        read(&mut keyset, None).0.expect("page 3");
        assert_eq!(fake.shelf.lock().unwrap().listed, 4);
    }

    #[test]
    fn a_listing_that_fails_for_any_reason_but_the_privilege_stops_the_run() {
        let fake = FakeMongo::serving(&FIRST, documents(4));
        fake.shelf.lock().unwrap().listing_fails = true;
        let (outcome, rows) = read(&mut source(&fake), None);
        let said = format!("{:#}", outcome.expect_err("an unanswered listing"));
        assert!(
            said.contains("listing MongoDB collection `shop.t` failed"),
            "{said}"
        );
        assert_eq!((rows, fake.shelf.lock().unwrap().finds), (0, 0));
    }

    #[test]
    fn a_collection_pinned_by_a_stored_cursor_refuses_one_created_again_before_any_read() {
        let fake = FakeMongo::serving(&SECOND, documents(4));
        let mut reader = source(&fake);
        reader.pin_incarnation("t", &crate::types::hex_bytes(&FIRST));
        let (outcome, rows) = read(&mut reader, None);
        assert_eq!(code(outcome), Some("RIVET_SOURCE_COLLECTION_NOT_FOUND"));
        assert_eq!((rows, fake.shelf.lock().unwrap().finds), (0, 0));
    }

    #[test]
    fn a_collection_pinned_through_the_source_trait_refuses_one_created_again() {
        let fake = FakeMongo::serving(&SECOND, documents(4));
        let mut reader = source(&fake);
        Source::pin_incarnation(&mut reader, "t", &crate::types::hex_bytes(&FIRST));
        let (outcome, rows) = read(&mut reader, None);
        assert_eq!(code(outcome), Some("RIVET_SOURCE_COLLECTION_NOT_FOUND"));
        assert_eq!((rows, fake.shelf.lock().unwrap().finds), (0, 0));
    }

    #[test]
    fn the_incarnation_of_a_collection_is_its_uuid_in_hex_and_a_view_has_none() {
        let fake = FakeMongo::serving(&FIRST, documents(1));
        let session = MongoSession::connect(&fake.url("shop"), None).expect("connect");
        assert_eq!(
            session.collection_incarnation("t").unwrap(),
            Some("01010101010101010101010101010101".to_string())
        );
        fake.shelf.lock().unwrap().view = true;
        assert_eq!(session.collection_incarnation("t").unwrap(), None);
        fake.shelf.lock().unwrap().uuid = None;
        assert_eq!(session.collection_incarnation("t").unwrap(), None);
    }

    #[test]
    fn a_worker_reads_under_the_uuid_its_run_pinned_not_the_one_it_finds() {
        let fake = FakeMongo::serving(&FIRST, documents(3));
        let mut probe = source(&fake);
        probe.confirm_collection("t").expect("the probe pins");
        let pinned = probe.read_incarnation("t").expect("the listed UUID");
        assert_eq!(pinned, crate::types::hex_bytes(&FIRST));
        fake.shelf.lock().unwrap().uuid = Some(SECOND.to_vec());
        let mut worker = source(&fake);
        Source::pin_incarnation(&mut worker, "t", &pinned);
        let (outcome, rows) = read(&mut worker, None);
        assert_eq!(code(outcome), Some("RIVET_SOURCE_COLLECTION_NOT_FOUND"));
        assert_eq!((rows, fake.shelf.lock().unwrap().finds), (0, 0));
    }

    #[test]
    fn a_source_without_a_pin_pins_the_collection_it_first_lists() {
        let fake = FakeMongo::serving(&FIRST, documents(1));
        let mut reader = source(&fake);
        assert_eq!(reader.read_incarnation("t"), None);
        reader
            .confirm_collection("t")
            .expect("the collection is listed");
        assert_eq!(
            reader.read_incarnation("t"),
            Some(crate::types::hex_bytes(&FIRST))
        );
        fake.shelf.lock().unwrap().uuid = Some(SECOND.to_vec());
        reader
            .confirm_collection("t")
            .expect_err("the second listing differs from the pin");
        assert_eq!(
            reader.read_incarnation("t"),
            Some(crate::types::hex_bytes(&FIRST))
        );
    }

    #[test]
    fn a_listing_the_role_may_not_read_refuses_nothing() {
        let fake = FakeMongo::serving(&FIRST, documents(4));
        fake.shelf.lock().unwrap().listing_denied = true;
        let (outcome, rows) = read(&mut source(&fake), None);
        outcome.expect("a denied listing fails open");
        assert_eq!(rows, 4);
    }

    #[test]
    fn a_view_listed_without_a_uuid_is_read() {
        let fake = FakeMongo::serving(&FIRST, documents(2));
        fake.shelf.lock().unwrap().view = true;
        let (outcome, rows) = read(&mut source(&fake), None);
        outcome.expect("a view has an empty UUID and stays readable");
        assert_eq!(rows, 2);
    }

    /// Lets `fake` answer a find by its filter, sort and limit, numbers of two types held equal, and by `$eq` each document as `by_id` gives it; gives the count of the finds by `$eq`.
    fn finds_by_id(
        fake: &FakeMongo,
        by_id: fn(Document) -> Option<Document>,
    ) -> Arc<std::sync::Mutex<usize>> {
        let all = fake.shelf.lock().unwrap().docs.clone();
        let asked_by_id = Arc::new(std::sync::Mutex::new(0));
        let count = asked_by_id.clone();
        let number = |id: &Bson| id.as_f64().or(id.as_i32().map(f64::from)).unwrap();
        fake.shelf.lock().unwrap().on_find = Some(Box::new(move |shelf, asked| {
            let filter = asked
                .get_document("filter")
                .and_then(|f| f.get_document("_id"));
            let bound = |op: &str| filter.as_ref().ok().and_then(|id| id.get(op)).map(number);
            let (same, past) = (bound("$eq"), bound("$gt"));
            *count.lock().unwrap() += usize::from(same.is_some());
            let id = |doc: &Document| doc.get("_id").map_or(0.0, number);
            let gives = |doc: &&Document| {
                same.is_none_or(|n| id(doc).total_cmp(&n).is_eq())
                    && past.is_none_or(|n| id(doc) > n)
            };
            let up_to = asked.get("limit").and_then(Bson::as_i64).unwrap_or(99);
            let mut found: Vec<_> = all.iter().filter(gives).cloned().collect();
            if same.is_some() {
                found = found.into_iter().filter_map(by_id).collect();
            }
            if asked
                .get_document("sort")
                .is_ok_and(|s| s.get_i32("_id") == Ok(-1))
            {
                found.reverse();
            }
            found.truncate(usize::try_from(up_to).unwrap());
            shelf.docs = found;
        }));
        asked_by_id
    }

    /// A view is not paged where the server does not find by its `_id` a document it gives; one that is gone stops nothing, nor does a collection.
    #[test]
    fn a_view_whose_ids_the_server_does_not_find_is_not_paged() {
        let asked = |view: bool, hi: i32, stage: &str, wire: i32| {
            let fake = FakeMongo::serving(&FIRST, documents(3));
            {
                let mut shelf = fake.shelf.lock().unwrap();
                (shelf.view, shelf.wire) = (view, wire);
                shelf.stages = vec![doc! { stage: { "_id": { "k": "$a" } } }];
            }
            finds_by_id(&fake, |_| None);
            let mut source = source(&fake);
            source.confirm_collection("t").unwrap();
            let span = Some((doc! { "_id": 0 }, doc! { "_id": hi }));
            source.vet_pages("t", Some(span), 0)
        };
        for stage in ["$set", "$addFields"] {
            let refused = asked(true, 2, stage, 17);
            assert_eq!(code(refused), Some("RIVET_SOURCE_KEYSET_KEY_UNORDERED"));
        }
        asked(true, 9, "$set", 17).expect("the document is gone");
        asked(false, 2, "$set", 17).expect("a collection is not asked");
        asked(true, 2, "$project", 17).expect("the server finds such an `_id`");
        asked(true, 2, "$set", 21).expect("MongoDB 7.0 is not asked");
    }

    /// A view that unites sources is not paged where two counts by `_id` both find fewer documents than it gives; one short count is a write between the two, and a view of one source is not counted.
    #[test]
    fn a_view_with_a_source_the_server_does_not_find_by_id_is_not_paged() {
        let set = doc! { "$set": { "_id": { "k": "$a" } } };
        let union = || vec![doc! { "$unionWith": { "coll": "b", "pipeline": [set.clone()] } }];
        for (stages, wire, counts, refused) in [
            (union(), 17, [3, 1, 1, 3], true),
            (union(), 17, [3, 2, 3, 3], false),
            (union(), 17, [3, 3, 1, 3], false),
            (union(), 21, [3, 1, 1, 3], false),
            (vec![set.clone()], 17, [3, 1, 1, 3], false),
            (vec![doc! { "$unionWith": "base" }], 17, [3, 1, 1, 3], false),
        ] {
            let fake = FakeMongo::serving(&[], vec![doc! { "_id": 1 }]);
            {
                let mut shelf = fake.shelf.lock().unwrap();
                (shelf.view, shelf.stages, shelf.counts) = (true, stages, counts.into());
                shelf.wire = wire;
            }
            let mut source = source(&fake);
            source.confirm_collection("t").unwrap();
            let paged = source.vet_pages("t", None, 0);
            let told = format!("{counts:?}: {paged:?}");
            assert_eq!(paged.is_err(), refused, "{told}");
            assert!(!refused || told.contains("gives 2 documents"), "{told}");
        }
    }

    /// A page of a view, or through a `mongos`, goes on to the last document of the `_id` it ends on and no further, and only a page that ends inside one is asked for it; a page of another collection ends at its limit. Ids that differ and are equal to the server stop a page that ends between them.
    #[test]
    fn a_page_of_a_view_ends_after_the_last_document_of_an_id() {
        let paged_as = |(view, mongos): (bool, bool),
                        docs: &[Document],
                        page,
                        batch: usize,
                        by_id: fn(Document) -> Option<Document>| {
            let fake = FakeMongo::serving(&FIRST, docs.to_vec());
            (
                fake.shelf.lock().unwrap().view,
                fake.shelf.lock().unwrap().mongos,
            ) = (view, mongos);
            let by_id = finds_by_id(&fake, by_id);
            let tuning = SourceTuning {
                batch_size: batch,
                batch_size_memory_mb: None,
                ..SourceTuning::from_config(None)
            };
            let (outcome, rows) = read_tuned(&mut source(&fake), Some(page), &tuning);
            let by_id = *by_id.lock().unwrap();
            (
                outcome.map_err(|e| crate::error::error_code(&e)),
                rows,
                by_id,
            )
        };
        let paged = |kind, docs: &[Document], page, batch| paged_as(kind, docs, page, batch, Some);
        let (view, routed, plain) = ((true, false), (false, true), (false, false));
        let docs = [1, 2, 2, 2, 3, 3].map(|id| doc! { "_id": id });
        assert_eq!(paged(routed, &docs, 2, 99), (Ok(()), 4, 1));
        assert_eq!(paged(view, &docs, 2, 99), (Ok(()), 4, 1));
        assert_eq!(paged(view, &docs, 4, 99), (Ok(()), 4, 0));
        assert_eq!(paged(view, &docs, 1, 99), (Ok(()), 1, 0));
        assert_eq!(paged(view, &docs, 7, 99), (Ok(()), 6, 0));
        assert_eq!(
            paged(view, &docs, 7, 2),
            (Ok(()), 6, 0),
            "a group over a batch"
        );
        assert_eq!(
            paged(view, &docs, 3, 1),
            (Ok(()), 4, 1),
            "a page ends inside it"
        );
        assert_eq!(paged(plain, &docs, 2, 99), (Ok(()), 2, 0));

        let nameless = [1, 2, 3, 4].map(|n| doc! { "n": n });
        for (page, batch, rows) in [(9, 2, 4), (4, 99, 4), (2, 99, 2)] {
            assert_eq!(paged(view, &nameless, page, batch), (Ok(()), rows, 0));
        }

        let refused = Err(Some("RIVET_SOURCE_KEYSET_KEY_UNORDERED"));
        let some_nameless = [doc! { "n": 1 }, doc! { "_id": 2 }];
        assert_eq!(paged(view, &some_nameless, 1, 99), (refused, 0, 0));
        let anew = |mut doc: Document| {
            doc.insert("n", 9);
            Some(doc)
        };
        assert_eq!(paged_as(view, &docs, 3, 1, anew).0, refused, "read anew");
        assert_eq!(paged_as(view, &docs, 3, 99, anew), (Ok(()), 4, 1));
        let twins = [doc! { "_id": 1 }, doc! { "_id": 1.0 }, doc! { "_id": 2 }];
        assert_eq!(paged(view, &twins, 1, 99), (refused, 0, 1));
        assert_eq!(paged(view, &twins, 2, 99), (Ok(()), 2, 0));
        let inside = [doc! { "_id": 1 }, doc! { "_id": 1 }, doc! { "_id": 1.0 }];
        assert_eq!(paged(view, &inside, 1, 99).0, refused);
        assert_eq!(paged(view, &inside, 1, 99).2, 1);
    }

    /// Two ids are one to the server only where their types, or a collation, allow it.
    #[test]
    fn two_ids_may_be_one_to_the_server() {
        use crate::source::mongo::id_types::may_be_one;
        let one = |a: Bson, b: Bson| may_be_one(&a, &b, false);
        let text = |s: &str| Bson::String(s.to_string());
        let decimal = |s: &str| Bson::Decimal128(s.parse().unwrap());
        assert!(one(Bson::Int32(1), Bson::Double(1.0)) && one(Bson::Int64(1), decimal("1.0")));
        assert!(one(Bson::Null, Bson::Undefined));
        let nan = || doc! { "k": f64::NAN }.into();
        assert!(one(nan(), nan()), "the server holds NaN equal to itself");
        assert!(one(text("a"), Bson::Symbol("a".into())));
        assert!(may_be_one(&text("a"), &text("A"), true));
        assert!(one(doc! { "k": [1] }.into(), doc! { "k": [1.0] }.into()));
        let past_a_double = [9_007_199_254_740_992, 9_007_199_254_740_993].map(Bson::Int64);
        let [a, b] = past_a_double;
        assert!(!one(a, b));
        assert!(!one(Bson::Int32(1), Bson::Int32(2)) && !one(Bson::Int32(1), Bson::Double(1.5)));
        assert!(!one(text("a"), text("A")) && !one(text("1"), Bson::Int32(1)));
        assert!(!one(
            Bson::ObjectId(mongodb::bson::oid::ObjectId::new()),
            Bson::ObjectId(mongodb::bson::oid::ObjectId::new())
        ));
        assert!(!one(doc! { "k": 1 }.into(), doc! { "j": 1 }.into()));
        assert!(!one(doc! { "k": 1 }.into(), doc! { "k": 1, "j": 1 }.into()));
        assert!(!one(
            vec![Bson::Int32(1)].into(),
            vec![Bson::Int32(2)].into()
        ));
    }

    /// The `_id` token a cursor, a floor or a ceiling carries.
    fn key(id: i32) -> String {
        encode_id_cursor(&Bson::Int32(id)).unwrap()
    }

    /// The `$match` and `$sample` stages of the last sample, by name in the order sent, and the window.
    fn sampled(fake: &FakeMongo) -> (Vec<String>, Document) {
        let asked = fake.shelf.lock().unwrap().sampled.take().expect("a sample");
        let stage = |b: &Bson| b.as_document().unwrap().clone();
        let stages: Vec<Document> = asked
            .get_array("pipeline")
            .unwrap()
            .iter()
            .map(stage)
            .collect();
        let names = stages.iter().flat_map(|s| s.keys().cloned()).collect();
        let window = stages.iter().find_map(|s| s.get_document("$match").ok());
        (names, window.expect("a window").clone())
    }

    /// The key bounds cut the sample at even quantiles; only a floor puts the window before the sample, which costs the server its random cursor.
    #[test]
    fn the_key_bounds_are_the_quantiles_of_a_sample_of_the_window() {
        let fake = FakeMongo::serving(&FIRST, documents(8));
        let mut run = source(&fake);
        let bounds = run.key_bounds("t", 4, None, None, 0).unwrap();
        assert_eq!(bounds, [key(2), key(4), key(6)]);
        assert_eq!(run.key_bounds("t", 2, None, None, 0).unwrap(), [key(4)]);
        let after = ["$sample", "$match", "$sort", "$project"].map(str::to_string);
        assert_eq!(sampled(&fake), (after.to_vec(), doc! {}));
        let bounds = run.key_bounds("t", 4, None, Some(&key(6)), 0).unwrap();
        assert_eq!(bounds, [key(2), key(4)], "a cut at the ceiling is no cut");
        assert_eq!(
            sampled(&fake),
            (after.to_vec(), doc! { "_id": { "$lte": 6 } })
        );
        run.key_bounds("t", 4, Some(&key(1)), Some(&key(6)), 0)
            .unwrap();
        let before = ["$match", "$sample", "$sort", "$project"].map(str::to_string);
        assert_eq!(
            sampled(&fake),
            (before.to_vec(), doc! { "_id": { "$gt": 1, "$lte": 6 } })
        );
        assert_eq!(
            run.key_bounds("t", 1, None, None, 0).unwrap(),
            Vec::<String>::new()
        );
        assert!(
            fake.shelf.lock().unwrap().sampled.is_none(),
            "one range needs no sample"
        );
        fake.shelf.lock().unwrap().docs = documents(1);
        assert_eq!(
            run.key_bounds("t", 4, None, None, 0).unwrap(),
            [key(0)],
            "one document cuts at itself: the ranges past it are empty"
        );
    }

    /// The ceiling is the highest `_id` past the anchor, and none on an empty window; a collection gone or with ids of two types is refused before any key is read.
    #[test]
    fn the_key_ceiling_is_the_newest_id_past_the_anchor() {
        let fake = FakeMongo::serving(&FIRST, documents(8));
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&asked);
        fake.shelf.lock().unwrap().on_find = Some(Box::new(move |shelf, find| {
            seen.lock().unwrap().push(find.clone());
            if find.get_document("filter").is_ok_and(|f| !f.is_empty()) {
                shelf.docs = documents(1);
            }
        }));
        let mut run = source(&fake);
        assert_eq!(
            run.key_ceiling("t", Some(&key(3)), 0).unwrap(),
            Some(key(0))
        );
        let last = asked.lock().unwrap().last().cloned().unwrap();
        assert_eq!(
            last.get_document("filter").unwrap(),
            &doc! { "_id": { "$gt": 3 } }
        );
        assert_eq!(last.get_document("sort").unwrap(), &doc! { "_id": -1 });
        fake.shelf.lock().unwrap().docs.clear();
        assert_eq!(run.key_ceiling("t", None, 0).unwrap(), None);
        fake.shelf.lock().unwrap().uuid = None;
        let gone = source(&fake).key_ceiling("t", None, 0).map(drop);
        assert_eq!(code(gone), Some("RIVET_SOURCE_COLLECTION_NOT_FOUND"));
        let mixed = FakeMongo::serving(&FIRST, documents(1));
        mixed.shelf.lock().unwrap().on_find = Some(Box::new(|shelf, _| {
            shelf.docs = vec![match shelf.finds {
                1 => doc! { "_id": 1 },
                _ => doc! { "_id": "one" },
            }];
        }));
        let refused = source(&mixed).key_bounds("t", 4, None, None, 0).map(drop);
        assert_eq!(code(refused), Some("RIVET_SOURCE_KEYSET_KEY_UNORDERED"));
        assert!(mixed.shelf.lock().unwrap().sampled.is_none());
    }

    /// Every read of an export carries the limit it was given, and the server's cut is the statement timeout's code; no limit, and the count of `--reconcile`, carry none.
    #[test]
    fn a_read_past_its_limit_is_cut_by_the_server() {
        let fake = FakeMongo::serving(&FIRST, documents(3));
        fake.shelf.lock().unwrap().works_ms = 5_000;
        let count = &crate::sql::Statement::in_test("SELECT COUNT(*) FROM t");
        let within = |limit_s: u64| {
            let mut run = source(&fake);
            let tuning = SourceTuning {
                statement_timeout_s: limit_s,
                ..SourceTuning::from_config(None)
            };
            let overrides = ColumnOverrides::default();
            let base = crate::sql::Statement::in_test("SELECT * FROM t");
            let request = ExportRequest::unwrapped(&base, &tuning, &overrides);
            [
                run.export(&request, &mut Rows::default()).map(drop),
                run.key_ceiling("t", None, limit_s).map(drop),
                run.key_bounds("t", 2, None, None, limit_s).map(drop),
                run.query_scalar_within(count, limit_s).map(drop),
            ]
        };
        for cut in within(1) {
            assert_eq!(code(cut), Some("RIVET_SOURCE_STATEMENT_TIMEOUT"));
        }
        for limit_s in [0, 6] {
            for read in within(limit_s) {
                read.expect("the server has the time");
            }
        }
        let counted = source(&fake).query_scalar(count).unwrap();
        assert_eq!(counted, Some("3".to_string()));
    }

    /// A range worker's page is bounded on both sides, and its `_id` types are checked once.
    #[test]
    fn a_range_page_asks_for_the_ids_past_its_floor_up_to_its_ceiling() {
        let fake = FakeMongo::serving(&FIRST, documents(3));
        let filters = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&filters);
        fake.shelf.lock().unwrap().on_find = Some(Box::new(move |_, find| {
            let filter = find.get_document("filter").cloned().unwrap_or_default();
            seen.lock().unwrap().push(filter);
        }));
        let (tuning, overrides) = (SourceTuning::from_config(None), ColumnOverrides::default());
        let (floor, ceil) = (key(1), key(2));
        let from = crate::types::CursorState {
            export_name: "e".into(),
            last_cursor_value: Some(floor),
            cursor_column: None,
            last_run_at: None,
        };
        let whole = crate::sql::Statement::in_test("SELECT * FROM t");
        let request = ExportRequest::unwrapped(&whole, &tuning, &overrides)
            .with_cursor(Some(&from))
            .with_upper_bound(Some(&ceil))
            .with_page_limit(10);
        let mut worker = source(&fake);
        let asked = |worker: &mut MongoSource| {
            filters.lock().unwrap().clear();
            worker.export(&request, &mut Rows::default()).unwrap();
            filters.lock().unwrap().clone()
        };
        let first = asked(&mut worker);
        assert_eq!(first.last(), Some(&doc! { "_id": { "$gt": 1, "$lte": 2 } }));
        assert_eq!(asked(&mut worker).len(), first.len() - 2);
    }

    /// Sessions of one server share one client while one of them lives; another TLS policy or a later session gets its own.
    #[test]
    fn the_sessions_of_a_server_share_one_client_while_one_is_open() {
        let fake = FakeMongo::serving(&FIRST, documents(1));
        let url = fake.url("shop");
        let open = |tls: Option<&TlsConfig>| MongoSession::connect(&url, tls).expect("connect");
        let (first, second) = (open(None), open(None));
        assert!(Arc::ptr_eq(&first.shared, &second.shared));
        let off = TlsConfig {
            mode: crate::config::TlsMode::Disable,
            ..TlsConfig::default()
        };
        assert!(!Arc::ptr_eq(&first.shared, &open(Some(&off)).shared));
        let held = Arc::downgrade(&first.shared);
        drop(first);
        assert!(held.upgrade().is_some(), "the second session holds it");
        drop(second);
        assert!(held.upgrade().is_none(), "the last session ends it");
        open(None);
    }

    /// The pool grows with the readers at work unless the URL caps it.
    #[test]
    fn the_pool_has_no_ceiling_of_the_driver_but_the_url_sets_one() {
        let ceiling = |url: &str| {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let mut opts = rt
                .block_on(async { ClientOptions::parse(url).await })
                .unwrap();
            default_pool_ceiling(&mut opts);
            opts.max_pool_size
        };
        assert_eq!(ceiling("mongodb://h/db"), Some(u32::MAX));
        assert_eq!(ceiling("mongodb://h/db?maxPoolSize=3"), Some(3));
    }

    #[test]
    fn the_listing_names_the_uuid_the_server_holds() {
        let fake = FakeMongo::serving(&FIRST, documents(1));
        let session = MongoSession::connect(&fake.url("shop"), None).expect("connect");
        assert_eq!(
            list_collection_uuids(&session, "t").unwrap(),
            Some(vec![FIRST.to_vec()])
        );
        fake.shelf.lock().unwrap().uuid = None;
        assert_eq!(
            list_collection_uuids(&session, "t").unwrap(),
            Some(Vec::new())
        );
        fake.shelf.lock().unwrap().listing_denied = true;
        assert_eq!(list_collection_uuids(&session, "t").unwrap(), None);
    }

    #[test]
    fn the_session_check_refuses_a_missing_collection_and_passes_a_listed_one() {
        let fake = FakeMongo::serving(&FIRST, documents(1));
        let session = MongoSession::connect(&fake.url("shop"), None).expect("connect");
        session.require_collection("t").expect("listed");
        fake.shelf.lock().unwrap().uuid = None;
        assert_eq!(
            crate::error::error_code(&session.require_collection("t").expect_err("missing")),
            Some("RIVET_SOURCE_COLLECTION_NOT_FOUND")
        );
    }

    /// The driver closes an open cursor in a task of the session's runtime.
    #[test]
    fn a_dropped_session_closes_every_cursor_it_opened() {
        let fake = FakeMongo::serving(&FIRST, Vec::new());
        fake.shelf.lock().unwrap().stream_cursor = 7;
        for _ in 0..40 {
            let session = MongoSession::connect(&fake.url("shop"), None).expect("connect");
            session
                .block_on(async { session.client().database("shop").watch().await })
                .map(drop)
                .expect("a stream opens on the fake server");
        }
        assert_eq!(fake.shelf.lock().unwrap().cursors_killed, 40);
    }

    #[test]
    fn a_detected_flat_id_is_labelled_by_the_collection_ids() {
        let fake = FakeMongo::serving(&FIRST, vec![doc! { "_id": "a", "v": 1 }]);
        let (mappings, _) = source(&fake)
            .flat_mappings(
                CollectionRead::of("SELECT * FROM t"),
                &ColumnOverrides::default(),
                None,
            )
            .expect("mappings");
        assert_eq!(mappings[0].source_native_type, "string");
        assert_eq!(
            mappings[0].fidelity,
            crate::types::TypeFidelity::LogicalString
        );
    }
}

#[cfg(test)]
mod no_cursor_timeout_tests {
    use crate::source::mongo::sets_no_cursor_timeout;

    /// An unconfigured `no_cursor_timeout` stays off whatever the collection looked like at open.
    #[test]
    fn no_cursor_timeout_is_set_only_when_configured_and_not_an_empty_view() {
        assert!(!sets_no_cursor_timeout(false, None));
        assert!(!sets_no_cursor_timeout(false, Some(&vec![1])));
        assert!(sets_no_cursor_timeout(true, None));
        assert!(sets_no_cursor_timeout(true, Some(&vec![1])));
        assert!(!sets_no_cursor_timeout(true, Some(&Vec::new())));
    }
}

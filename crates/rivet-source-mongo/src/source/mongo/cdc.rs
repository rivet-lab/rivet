//! **Layer: Execution** — MongoDB CDC via change streams.

use crate::error::codes;
use crate::source::mongo;
use crate::source::mongo::column_grants;
use crate::source::mongo::errors::{MONGO, Mongo as _};
use crate::source::mongo::id_types;
use anyhow::OrCode as _;
use futures_util::TryStreamExt as _;
use mongodb::action::Action;
use mongodb::bson::{Document, doc};
use mongodb::change_stream::ChangeStream as DriverStream;
use mongodb::change_stream::event::OperationType;
use mongodb::options::{FullDocumentBeforeChangeType, FullDocumentType};

use crate::config::TlsConfig;
use crate::error::Result;
use crate::source::cdc::value::RivetValue;
use crate::source::cdc::{
    ChangeEvent, ChangeOp, ChangeStream, DrainMode, OpenedKeys, Position, ReadableColumns, Waiting,
};
use crate::source::mongo::broken_text::{Reader, readable};
use crate::source::mongo::stored::StoredEvent;
use crate::source::mongo::stream_cursor::HeldStream;
use crate::source::mongo::{DocumentText, MongoSession, id_to_string};
use std::collections::HashMap;

/// What a MongoDB change stream asks of the server and the login, put before a start-up error rivet did not raise itself.
pub(crate) const MONGO_CDC_HINT: &str = "if this is a setup error: MongoDB change streams require a replica set (a single-node replica set is fine) — a standalone mongod cannot watch(); the reader needs a role that can run changeStream (readAnyDatabase / read on the db) (connect with directConnection=true to a port-mapped single-node set) — see the 'Prerequisites' section of docs/reference/mongodb.md";

/// The two fixed image columns, matching the batch JSON-blob schema.
static IMAGE_NAMES: std::sync::LazyLock<std::sync::Arc<[String]>> =
    std::sync::LazyLock::new(|| {
        std::sync::Arc::from(vec!["_id".to_string(), "document".to_string()])
    });

/// The image columns of a collection whose rows carry the type of each `_id`.
static TYPED_IMAGE_NAMES: std::sync::LazyLock<std::sync::Arc<[String]>> =
    std::sync::LazyLock::new(|| {
        let names = ["_id", id_types::ID_TYPE, "document"];
        std::sync::Arc::from(names.map(str::to_string).to_vec())
    });

pub(crate) struct MongoChangeStream {
    /// Before `session`: fields drop in order, and the session waits for its cursors.
    stream: HeldStream<StoredEvent>,
    session: MongoSession,
    capture: Capture,
    /// The end of the oplog when the run opened.
    end: OpenBound,
    reading: Reading,
    ids: IdWatch,
    /// Orders events that share a clusterTime.
    clock: OrdinalClock,
    /// What the open read of the collections, for the schema.
    opened: OpenedKeys,
}

/// How far a stream reads.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reading {
    /// Up to the end of the oplog at open (the scheduler model).
    ToTheEnd,
    /// On, waiting for more: whether it read the oplog to its end at open, and an event since it last paused.
    On { caught_up: bool, woke: bool },
    /// No further: at the token up to which every change was handed out, none when the stream left a change it had read or lost its cursor.
    Over(Option<Position>),
}

impl Reading {
    /// How a stream that had caught up before, or did with this read, reads on after an event, `woke`, or none; it is over at a cursor the server closed.
    fn after([before, now]: [bool; 2], woke: bool, alive: bool) -> Self {
        match woke || alive {
            true => Self::On {
                caught_up: before || now,
                woke,
            },
            false => Self::Over(None),
        }
    }
}

/// What a stream captures and how it renders it.
struct Capture {
    /// How `document` is written.
    text: DocumentText,
    /// The watched database — the `schema` field of every emitted change.
    db_name: String,
    /// The collections this export captures, so a DDL event can be told apart from one on another collection.
    tables: Vec<String>,
    /// The collections whose events the server filters to a view's fields (`columns_from: grants`).
    projected: Vec<String>,
}

impl Capture {
    /// The change `cse` carries under `stamp`, with the type of its `_id` when `typed`: a marker without a row when it touches only fields the policy hides.
    fn deliver(&self, cse: StoredEvent, stamp: (u64, u64), typed: bool) -> Result<ChangeEvent> {
        let hidden_only = seeded!(
            "mongo-cdc-hidden-only-update-delivered",
            false,
            column_grants::is_hidden_only_update(
                &self.projected,
                cse.ns.as_ref().and_then(|n| n.coll.as_deref()),
                &cse.operation_type,
                cse.update_description.as_ref(),
            )
        );
        if hidden_only {
            boundary_marker(&cse, stamp)
        } else {
            to_change_event(cse, self.text, &self.db_name, stamp, typed)
        }
    }
}

/// The end of the oplog when a run opened: what a bounded one drains up to.
struct OpenBound {
    /// The stream's resume-token `_data` at open.
    target: Option<String>,
    /// Cluster time at open, kept by a bounded run: an event past it arrived after the run opened.
    at: Option<mongodb::bson::Timestamp>,
    /// The resume-token clusterTime the drain must reach before it stops; see `token_floor`.
    floor: Option<mongodb::bson::Timestamp>,
}

impl OpenBound {
    /// Whether an event of `cluster_time` says that the oplog was read to this end.
    fn passed_by(&self, cluster_time: Option<mongodb::bson::Timestamp>) -> bool {
        self.floor
            .is_some_and(|floor| cluster_time.is_some_and(|at| at >= floor))
    }

    /// Whether an empty batch at token `read_to` says that the oplog was read to this end.
    fn reached(&self, read_to: Option<&str>) -> bool {
        idle_poll_stops(
            read_to,
            self.target.as_deref(),
            self.floor,
            std::time::Duration::ZERO,
        )
    }

    /// Whether an empty batch at token `read_to` ends the drain; `waiting` is since when it is short of the bound.
    fn ends_at(&self, read_to: Option<&str>, waiting: &mut Option<std::time::Instant>) -> bool {
        let unmet = bound_unmet(read_to, self.target.as_deref(), self.floor);
        if unmet {
            waiting.get_or_insert_with(std::time::Instant::now);
        }
        let waited = waiting.map_or(std::time::Duration::ZERO, |t| t.elapsed());
        let stops = idle_poll_stops(read_to, self.target.as_deref(), self.floor, waited);
        if stops && unmet {
            log::warn!(target: "rivet::source::mongo::cdc",
                "mongodb cdc: the change stream did not reach the cluster time \
                 the run opened at within {}s (a shard is not advancing its \
                 resume token); the run stops here and the writes still \
                 pending arrive on the next run from the checkpoint",
                BOUND_WAIT_CEILING.as_secs()
            );
        }
        stops
    }
}

/// The `_id` types a stream delivers, and what it refuses and warns of them.
struct IdWatch {
    /// The collections a keyed `load:` merges by `_id`; a second `_id` type in one is refused unless its rows carry the type.
    keyed_tables: Vec<String>,
    /// The `_id` types delivered per collection, persisted in the checkpoint.
    delivered: id_types::IdTypes,
    /// Heterogeneous-`_id` warn state, mirroring the batch full-scan warning ([`super::MongoSource::warn_if_heterogeneous_id`]).
    first: Option<Option<u8>>,
    warned: bool,
}

impl IdWatch {
    /// Record the `_id` of `cse`, refused as a second type of a keyed collection whose rows carry none, and say whether its rows do; the first mix they do not tell apart is warned of.
    fn admit(&mut self, cse: &StoredEvent) -> Result<bool> {
        let key = cse.key()?;
        let collection = cse.ns.as_ref().and_then(|n| n.coll.as_deref());
        id_types::admit_change(
            &mut self.delivered,
            &self.keyed_tables,
            collection,
            key.as_ref(),
        )?;
        if collection.is_some_and(|c| self.delivered.is_typed(c)) {
            return Ok(true);
        }
        let bracket = key
            .as_ref()
            .and_then(|dk| dk.get("_id"))
            .and_then(mongo::id_bracket);
        if hetero_should_warn(&mut self.first, self.warned, bracket) {
            log::warn!(target: "rivet::source::mongo::cdc",
                "mongodb cdc: heterogeneous `_id` types across the \
                 change stream: {}",
                mongo::hetero_id_guidance()
            );
            self.warned = true;
        }
        Ok(false)
    }
}

/// Counts events sharing one clusterTime from 0; a resume restores it from the checkpoint's `ct` and `ord`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct OrdinalClock {
    ct: u64,
    ord: u64,
}

impl OrdinalClock {
    /// The clock a checkpoint left behind; a checkpoint without `ct` and `ord` starts at zero.
    pub(crate) fn from_checkpoint(v: &serde_json::Value) -> Self {
        let n = |k: &str| v.get(k).and_then(serde_json::Value::as_u64).unwrap_or(0);
        Self {
            ct: n("ct"),
            ord: n("ord"),
        }
    }

    /// The `(ct, ord)` of the next event at this clusterTime; a checkpoint's `ord` that has no next one is refused, since two events would share a place.
    pub(crate) fn stamp(&mut self, ct: u64) -> Result<(u64, u64)> {
        self.ord = if ct == self.ct {
            self.ord.checked_add(1).ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::SOURCE_CDC_CHECKPOINT_INVALID,
                    format!(
                        "mongodb cdc: the checkpoint's `ord` {} has no next value",
                        self.ord
                    ),
                )
            })?
        } else {
            0
        };
        self.ct = ct;
        Ok((ct, self.ord))
    }
}

/// The `(ct, ord)` of an event, or the refusal for an event the server sent without a clusterTime.
fn stamp_event(
    clock: &mut OrdinalClock,
    cluster_time: Option<mongodb::bson::Timestamp>,
) -> Result<(u64, u64)> {
    match cluster_time {
        Some(t) => clock.stamp(cluster_time_u64(t)),
        None => crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "mongodb cdc: the server sent a change event with no clusterTime, which every \
             change event of MongoDB 4.4 and later carries; rivet cannot order that event \
             against the ones around it, so nothing after it was read. Point `source.url` \
             at a MongoDB 4.4 or later replica set or sharded cluster, then re-run"
        ),
    }
}

/// A clusterTime as one integer, seconds in the high half and the increment in the low.
fn cluster_time_u64(t: mongodb::bson::Timestamp) -> u64 {
    (u64::from(t.time) << 32) + u64::from(t.increment)
}

/// How a whole-db change-stream operation is handled.
#[derive(Debug, PartialEq, Eq)]
enum OpClass {
    Row,
    Skip,
    Invalidate,
}

/// Whether the stream captures collection `coll` of `db`; one with no configured collection captures every one.
fn captures(configured: &[String], db: &str, coll: &str) -> bool {
    let mongo = crate::config::SourceType::Mongo;
    let named = |t: &String| crate::source::cdc::sink::table_matches(mongo, t, db, coll);
    configured.is_empty() || configured.iter().any(named)
}

/// Whether a DDL event drops or renames a captured collection — every one of them, for `dropDatabase`.
fn ddl_removes_a_capture(
    op: &OperationType,
    coll: Option<&str>,
    db: &str,
    configured: &[String],
) -> bool {
    match (op, coll) {
        (OperationType::DropDatabase, _) => true,
        (OperationType::Drop | OperationType::Rename, None) => true,
        (OperationType::Drop | OperationType::Rename, Some(c)) => captures(configured, db, c),
        _ => false,
    }
}

/// The refusal of an invalidated change stream.
fn invalidated() -> anyhow::Error {
    crate::source::cdc::checkpoint_identity::truncated(
        "mongodb cdc: the change stream was INVALIDATED (the watched \
         database was dropped, or a captured collection dropped/renamed). \
         The resume token is no longer usable — re-create the capture from \
         a fresh checkpoint after confirming the source state.",
    )
}

/// Refuse the DDL event `cse` when it removes or replaces a captured collection.
fn refuse_a_ddl_event(cse: &StoredEvent, db: &str, configured: &[String]) -> Result<()> {
    let coll = cse.ns.as_ref().and_then(|n| n.coll.as_deref());
    let to = cse.to.as_ref();
    let to = to.and_then(|n| Some((n.db.as_str(), n.coll.as_deref()?)));
    match ddl_refusal(&cse.operation_type, coll, to, db, configured) {
        Some(why) => Err(crate::source::cdc::checkpoint_identity::truncated(why)),
        None => Ok(()),
    }
}

/// Whether the stream had read an event of `cluster_time` when it saved a token of the time `saved`.
fn was_read(
    cluster_time: Option<mongodb::bson::Timestamp>,
    saved: Option<mongodb::bson::Timestamp>,
) -> bool {
    matches!((cluster_time, saved), (Some(ct), Some(at)) if ct <= at)
}

/// How long a check looks for a removed collection between the checkpoint and now.
const REMOVAL_LOOK: std::time::Duration = std::time::Duration::from_secs(60);

/// Refuse a resume token the oplog lost, or one a captured collection was dropped or renamed after; reads only those events.
pub(crate) fn refuse_a_removed_capture(
    url: &str,
    tls: Option<&TlsConfig>,
    from: &Position,
    configured: &[String],
) -> Result<()> {
    let session = MongoSession::connect(url, tls)?;
    let db = session.db().to_string();
    let now = session
        .block_on(server_identity(session.client(), &db))
        .mongo()?
        .get_timestamp("operationTime")
        .ok();
    let place = token_data(&from.0);
    let removals = doc! { "operationType": {
        "$in": ["drop", "rename", "dropDatabase", "invalidate"]
    } };
    let removals = column_grants::kept_events(vec![removals], place.as_deref());
    let saved = place.as_deref().and_then(token_time);
    let token = decode_resume_token(&from.0)?;
    let mut stream = session.held(session.block_on(async {
        let database = session.client().database(&db);
        let watch = database
            .watch()
            .pipeline([removals])
            .max_await_time(std::time::Duration::from_millis(500));
        match saved {
            Some(at) => watch.start_at_operation_time(at).await,
            None => watch.resume_after(token).await,
        }
        .map(DriverStream::with_type::<StoredEvent>)
        .map_err(diagnose_stream_error)
    })?);
    let since = std::time::Instant::now();
    loop {
        match session
            .block_on(stream.driver.next_if_any())
            .map_err(diagnose_stream_error)?
        {
            Some(cse) if past_time_bound(true, cse.cluster_time, now) => return Ok(()),
            Some(cse) if was_read(cse.cluster_time, saved) => {}
            Some(cse) if classify_op(&cse.operation_type) == OpClass::Invalidate => {
                return Err(invalidated());
            }
            Some(cse) => refuse_a_ddl_event(&cse, &db, configured)?,
            None => {
                let token = stream.driver.resume_token();
                let reached = token.and_then(|t| serde_json::to_value(&t).ok());
                let reached = reached.as_ref().and_then(token_data);
                if reached.is_none_or(|data| token_reached_bound(&data, now)) {
                    return Ok(());
                }
                if since.elapsed() > REMOVAL_LOOK {
                    log::warn!(target: "rivet::source::mongo::cdc",
                        "mongodb cdc: the changes since the checkpoint were not all looked through within {}s, \
                         so a captured collection dropped after it may be unnoticed here; the run refuses it",
                        REMOVAL_LOOK.as_secs()
                    );
                    return Ok(());
                }
            }
        }
    }
}

/// The refusal of a DDL event that removes a captured collection or renames another one onto it.
fn ddl_refusal(
    op: &OperationType,
    coll: Option<&str>,
    to: Option<(&str, &str)>,
    db: &str,
    configured: &[String],
) -> Option<String> {
    if ddl_removes_a_capture(op, coll, db, configured) {
        return Some(dropped_capture_message(op, db, coll));
    }
    let (to_db, to_coll) = to.filter(|(to_db, to_coll)| {
        *op == OperationType::Rename && *to_db == db && captures(configured, db, to_coll)
    })?;
    seeded!(
        "mongo-cdc-rename-onto-a-capture-read-on",
        None,
        Some(format!(
            "mongodb cdc: `{db}.{}` was renamed onto the captured collection `{to_db}.{to_coll}`, \
             and a change stream carries no per-document changes for that: reading on would leave \
             the documents the collection held live in the destination and miss the ones the \
             renamed collection brought. {}",
            coll.unwrap_or_default(),
            crate::source::cdc::checkpoint_identity::RECOVER
        ))
    )
}

/// Refuse a captured collection that left the source without per-document deletes.
fn dropped_capture_message(op: &OperationType, db: &str, coll: Option<&str>) -> String {
    let what = coll.map_or_else(
        || format!("database `{db}`"),
        |c| format!("collection `{db}.{c}`"),
    );
    format!(
        "mongodb cdc: captured {what} was removed by `{op:?}`, and a change stream carries no \
         per-document deletes for that — skipping it would leave every document it held live in \
         the destination. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

fn classify_op(op: &OperationType) -> OpClass {
    #[expect(clippy::wildcard_enum_match_arm)]
    match op {
        OperationType::Insert
        | OperationType::Update
        | OperationType::Replace
        | OperationType::Delete => OpClass::Row,
        OperationType::Invalidate => OpClass::Invalidate,
        _ => OpClass::Skip,
    }
}

/// The `_data` keystring of a resume token, whose lexical order is oplog order.
fn token_data(v: &serde_json::Value) -> Option<String> {
    rivet_core::facade::change_order::MONGO.text(v, "_data")
}

/// `token_data` is the resume token's identity — the string every bound and resume decision compares.
#[cfg(test)]
mod token_data_tests {
    use crate::source::mongo::cdc::token_data;

    #[test]
    fn token_data_plucks_the_data_string_and_nothing_else() {
        assert_eq!(
            token_data(&serde_json::json!({ "_data": "82ABCD" })),
            Some("82ABCD".to_string())
        );
        assert_eq!(
            token_data(&serde_json::json!({ "_data": "" })),
            Some(String::new()),
            "an EMPTY _data is still a token — collapsing it to None would make \
             an empty-token checkpoint re-anchor instead of resuming"
        );
        for absent in [
            serde_json::json!({}),
            serde_json::json!({ "_data": 7 }),
            serde_json::json!({ "other": "82ABCD" }),
            serde_json::Value::Null,
        ] {
            assert_eq!(
                token_data(&absent),
                None,
                "{absent}: no string _data means NO token — inventing one would \
                 compare bounds against a fiction"
            );
        }
    }
}

/// How long a drain waits, once its token is past the open-time target, for the token to reach the open-time clusterTime bound.
const BOUND_WAIT_CEILING: std::time::Duration = std::time::Duration::from_secs(120);

/// An empty poll ends the drain once the token is past the open-time target and has reached the open-time clusterTime bound, or has waited `BOUND_WAIT_CEILING` for it, or when there is no target.
fn idle_poll_stops(
    advanced: Option<&str>,
    target: Option<&str>,
    bound: Option<mongodb::bson::Timestamp>,
    waited: std::time::Duration,
) -> bool {
    match (advanced, target) {
        (Some(cur), Some(tgt)) => {
            cur > tgt
                && (token_reached_bound(
                    cur,
                    seeded!("mongo-cdc-stops-before-the-open-time-bound", None, bound),
                ) || seeded!(
                    "mongo-cdc-bound-wait-has-no-ceiling",
                    waited > std::time::Duration::MAX,
                    waited >= BOUND_WAIT_CEILING
                ))
        }
        (_, None) => true,
        _ => false,
    }
}

/// Whether the token is past the open-time target while still below the open-time clusterTime bound, the one state `BOUND_WAIT_CEILING` limits.
fn bound_unmet(
    advanced: Option<&str>,
    target: Option<&str>,
    bound: Option<mongodb::bson::Timestamp>,
) -> bool {
    advanced
        .zip(target)
        .is_some_and(|(cur, tgt)| cur > tgt && !token_reached_bound(cur, bound))
}

/// Whether a `hello` answer comes from a `mongos` router, which names itself `isdbgrid` in `msg`.
fn is_mongos(hello: &mongodb::bson::Document) -> bool {
    hello.get_str("msg") == Ok("isdbgrid")
}

/// The clusterTime a resume token must reach before a bounded drain stops.
fn token_floor(
    bound: Option<mongodb::bson::Timestamp>,
    sharded: bool,
) -> Option<mongodb::bson::Timestamp> {
    bound.map(|b| {
        match (
            seeded!(
                "mongo-cdc-sharded-drain-stops-at-the-bound-tick",
                false,
                sharded
            ),
            b.increment.checked_add(1),
        ) {
            (true, Some(increment)) => mongodb::bson::Timestamp {
                time: b.time,
                increment,
            },
            (true, None) => mongodb::bson::Timestamp {
                time: b.time + 1,
                increment: 0,
            },
            (false, _) => b,
        }
    })
}

/// Whether the clusterTime a resume token's `_data` opens with (`82` + seconds + increment, big-endian hex) is at or past `bound`.
fn token_reached_bound(data: &str, bound: Option<mongodb::bson::Timestamp>) -> bool {
    let Some(b) = bound else { return true };
    token_time(data).is_none_or(|ct| ct >= b)
}

/// The cluster time a resume token's `_data` opens with.
fn token_time(data: &str) -> Option<mongodb::bson::Timestamp> {
    let rest = data.strip_prefix("82").filter(|rest| rest.len() >= 16)?;
    Some(mongodb::bson::Timestamp {
        time: u32::from_str_radix(rest.get(..8)?, 16).ok()?,
        increment: u32::from_str_radix(rest.get(8..16)?, 16).ok()?,
    })
}

/// How the server that answered `hello` is deployed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Deployment {
    ReplicaSet,
    /// A sharded cluster, reached through `mongos`.
    Sharded,
    /// A lone server, the one deployment without change streams.
    Standalone,
}

impl Deployment {
    /// The deployment a `hello` answer describes.
    fn of(hello: &Document) -> Self {
        if hello.contains_key("setName") {
            Self::ReplicaSet
        } else if is_mongos(hello) && seeded!("mongo-doctor-calls-a-mongos-standalone", false, true)
        {
            Self::Sharded
        } else {
            Self::Standalone
        }
    }
}

/// Refuse a standalone server, which serves no change stream.
fn refuse_a_standalone(session: &MongoSession) -> Result<()> {
    let hello = session
        .block_on(server_identity(session.client(), session.db()))
        .mongo()?;
    if Deployment::of(&hello) != Deployment::Standalone {
        return Ok(());
    }
    seeded!(
        "mongo-standalone-uncoded",
        Ok(()),
        Err(crate::error::coded(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            STANDALONE_MESSAGE,
        ))
    )
}

/// Refuse a server that serves no change stream and a login that may not open one, by opening one and dropping it.
pub(crate) fn refuse_an_unreadable_log(url: &str, tls: Option<&TlsConfig>) -> Result<()> {
    let session = MongoSession::connect(url, tls)?;
    refuse_a_standalone(&session)?;
    seeded!(
        "check-skips-the-right-to-read-the-log",
        Ok(()),
        session
            .block_on(async { session.client().database(session.db()).watch().await })
            .map(|stream| drop(session.held(stream)))
            .map_err(diagnose_stream_error)
    )
}

/// The server's error for a login without the right a command needs.
const UNAUTHORIZED: i32 = 13;

/// Whether the server refused the command for want of a right.
fn is_unauthorized(e: &mongodb::error::Error) -> bool {
    matches!(e.kind.as_ref(), mongodb::error::ErrorKind::Command(c) if c.code == UNAUTHORIZED)
}

/// The TIME bound: an event whose `cluster_time` is past the open-time cluster time arrived AFTER we opened.
fn past_time_bound(
    until_current: bool,
    cluster_time: Option<mongodb::bson::Timestamp>,
    bound: Option<mongodb::bson::Timestamp>,
) -> bool {
    until_current && matches!((cluster_time, bound), (Some(ct), Some(b)) if ct > b)
}

/// Run the server-identity command, tolerating servers that predate `hello`.
async fn server_identity(
    client: &mongodb::Client,
    db: &str,
) -> std::result::Result<mongodb::bson::Document, mongodb::error::Error> {
    match client.database(db).run_command(doc! { "hello": 1 }).await {
        Ok(d) => Ok(d),
        Err(hello_err) => client
            .database(db)
            .run_command(doc! { "isMaster": 1 })
            .await
            .map_err(|_is_master_err| hello_err),
    }
}

/// The open-time cluster-time bound a `until_current` run MUST have, or a loud refusal explaining why the run cannot be bounded.
pub(crate) fn until_current_bound(
    until_current: bool,
    operation_time: Option<mongodb::bson::Timestamp>,
    probe_error: Option<String>,
) -> Result<Option<mongodb::bson::Timestamp>> {
    if !until_current
        || seeded!(
            "mongo-cdc-bounded-run-without-a-bound",
            operation_time.is_none(),
            false
        )
    {
        return Ok(None);
    }
    operation_time.map(Some).ok_or_else(|| {
        let cause = match probe_error {
            Some(e) => format!("the server answered: {e}"),
            None => "the server answered without an `operationTime`".to_string(),
        };
        anyhow::Error::new(crate::error::CodedError::new(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            format!(
                "mongo cdc: `until_current: true` needs the cluster time at open, and {cause}. \
             Unlike the SQL engines, a MongoDB change stream has no catch-up exit to fall \
             back on: without this bound the run would keep draining under any ongoing \
             writes and NEVER terminate, so continuing would hang rather than finish late. \
             Check the connection's permissions and that the source is a replica set / \
             sharded cluster (a standalone reports no operationTime and cannot serve change \
             streams at all), or set `until_current: false` to stream continuously."
            ),
        ))
    })
}

/// Persist a resume token as a [`Position`] losslessly, stamped with its `(clusterTime, ordinal)`.
fn encode_resume_token(
    token: &mongodb::change_stream::event::ResumeToken,
    (ct, ord): (u64, u64),
) -> Result<Position> {
    let bson = mongodb::bson::to_bson(token).or_code(&codes::INTERNAL_SOURCE_INVARIANT)?;
    let doc = bson.as_document().ok_or_else(|| {
        anyhow::Error::new(crate::error::CodedError::new(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            "mongodb cdc: resume token is not a BSON document".to_string(),
        ))
    })?;
    let mut buf = Vec::new();
    doc.to_writer(&mut buf)
        .or_code(&codes::INTERNAL_SOURCE_INVARIANT)?;
    let hex = mongo::bytes_to_hex(&buf);
    let data = doc.get_str("_data").ok();
    if data.is_none() && doc.get("_data").is_some() {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "mongodb cdc: resume token `_data` is not a string (a pre-4.2 BinData \
             token?) — refusing to emit an unorderable __pos; every token from \
             this server has the same shape, so the remedy is upgrading the \
             server (support floor is MongoDB 4.4)"
        );
    }
    Ok(Position::new(
        serde_json::json!({ "_data": data, "rt": hex, "ct": ct, "ord": ord }),
    ))
}

/// Refuse a checkpoint whose resume token does not decode, with what the decoder said.
fn damaged_token(why: impl std::fmt::Display) -> anyhow::Error {
    crate::source::cdc::checkpoint_identity::checkpoint_invalid(format!(
        "mongodb cdc: the resume token in the checkpoint is damaged ({why}). {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    ))
}

/// Inverse of [`encode_resume_token`], with a fallback to the pre-lossless `serde_json` form so an older checkpoint still resolves.
pub fn decode_resume_token(
    v: &serde_json::Value,
) -> Result<mongodb::change_stream::event::ResumeToken> {
    if let Some(hex) = v.get("rt").and_then(|x| x.as_str()) {
        let bytes = crate::source::mongo::hex_to_bytes(hex).map_err(damaged_token)?;
        let doc = Document::from_reader(&bytes[..]).map_err(damaged_token)?;
        return mongodb::bson::from_bson(mongodb::bson::Bson::Document(doc)).map_err(damaged_token);
    }
    if let Some(data) = v.get("_data").and_then(|x| x.as_str()) {
        return serde_json::from_value(serde_json::json!({ "_data": data })).map_err(damaged_token);
    }
    Err(crate::source::cdc::checkpoint_identity::checkpoint_invalid(
        format!(
            "mongodb cdc: unrecognized resume-token checkpoint shape \
         (expected an `rt` hex string or a `_data` string): {v}"
        ),
    ))
}

/// The resume token a run opens its stream from: the checkpoint's, or the one of this moment on a first run.
fn opens_from(
    session: &MongoSession,
    db: &str,
    loaded: Option<&Position>,
) -> Result<Option<mongodb::change_stream::event::ResumeToken>> {
    match loaded {
        Some(pos) => decode_resume_token(&pos.0).map(Some),
        None => seeded!(
            "mongo-cdc-first-run-without-an-anchor",
            Ok(None),
            token_now(session, db).map(Some)
        ),
    }
}

/// The resume token of this moment: a stream that matches no event opens on an empty batch, the only one the driver gives a token for.
fn token_now(
    session: &MongoSession,
    db: &str,
) -> Result<mongodb::change_stream::event::ResumeToken> {
    let nothing = doc! { "$match": { "operationType": { "$in": [] } } };
    let opened = session
        .block_on(async {
            session
                .client()
                .database(db)
                .watch()
                .pipeline([nothing])
                .await
        })
        .map_err(diagnose_stream_error)?;
    let stream = session.held(opened);
    stream.driver.resume_token().ok_or_else(no_token_now)
}

/// The refusal of a server that opens a change stream without a resume token: a baseline over it would lose every change made while it is read.
fn no_token_now() -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        "mongodb cdc: the server opened a change stream without a resume token, so the first \
         run has no position to start from; upgrade the server (support floor is MongoDB 4.4)"
            .to_string(),
    ))
}

/// `known` with the `_id` types the collections `of` the stream hold, the keyed ones refused as [`id_types::guard_keyed`] does, and the schema of each one read whose rows carry no type.
fn read_id_types(
    session: &MongoSession,
    known: id_types::IdTypes,
    of: (&[String], &[String]),
    anew: bool,
) -> Result<(id_types::IdTypes, OpenedKeys)> {
    let (configured, keyed) = of;
    let mut spans = Vec::new();
    let mut ask = |c: &str| {
        let span = id_types::id_span_on(session, c)?;
        spans.push((c.to_string(), span.clone()));
        Ok(span)
    };
    let types = id_types::guard_keyed(known, keyed, anew, &mut ask)?;
    let types = id_types::note_unkeyed(types, configured, keyed, &mut ask);
    let untyped = spans.into_iter().filter(|(c, _)| {
        !types.is_typed(c) && seeded!("mongo-cdc-asks-the-id-range-again", false, true)
    });
    let told = untyped.map(|(c, span)| mongo::facts_of_span(&span).map(|facts| (c, facts)));
    let opened = OpenedKeys::with_facts(told.collect::<Result<Vec<_>>>()?);
    Ok((types, opened))
}

impl MongoChangeStream {
    /// Open a database-wide change stream, resuming from `checkpoint` when one exists (else starting at the current oplog position).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open(
        url: &str,
        tls: Option<&TlsConfig>,
        checkpoint: Option<&std::path::Path>,
        text: DocumentText,
        mode: DrainMode,
        configured_tables: &[String],
        keyed_tables: &[String],
        grants: Option<&HashMap<String, ReadableColumns>>,
    ) -> Result<Self> {
        let until_current = mode.is_bounded();
        let session = MongoSession::connect(url, tls)?;
        let db_name = session.db().to_string();
        let loaded = checkpoint.map(Position::load).transpose()?.flatten();
        let is_fresh = loaded.is_none();
        let from = opens_from(&session, &db_name, loaded.as_ref())?;
        let clock = loaded
            .as_ref()
            .map(|pos| {
                seeded!(
                    "mongo-cdc-ordinal-restarts-on-resume",
                    OrdinalClock::default(),
                    OrdinalClock::from_checkpoint(&pos.0)
                )
            })
            .unwrap_or_default();
        let known = loaded
            .as_ref()
            .map(|pos| id_types::IdTypes::from_checkpoint(&pos.0))
            .unwrap_or_default();
        let anew = checkpoint.is_some() && loaded.is_none();
        let (id_types, opened) =
            read_id_types(&session, known, (configured_tables, keyed_tables), anew)?;
        let place = loaded.as_ref().and_then(|pos| token_data(&pos.0));
        let cap = probe_capability_on(&session);
        cap.log_tier();
        let stream = session
            .block_on(async {
                session
                    .client()
                    .database(&db_name)
                    .watch()
                    .full_document(FullDocumentType::UpdateLookup)
                    .optional(cap.before_image_request(), |w, v| {
                        w.full_document_before_change(v)
                    })
                    .pipeline(column_grants::stream_pipeline(
                        configured_tables,
                        place.as_deref(),
                        grants,
                    ))
                    .max_await_time(std::time::Duration::from_millis(500))
                    .resume_after(from.clone())
                    .await
                    .map(DriverStream::with_type)
            })
            .map_err(diagnose_stream_error)?;
        let stream = session.held(stream);
        refuse_absent_collections(&session, (url, tls), configured_tables, loaded.as_ref())?;
        let end = open_bound(&session, &db_name, read_to(&stream.driver), until_current)?;
        let this = Self {
            session,
            stream,
            capture: Capture {
                text,
                db_name,
                tables: configured_tables.to_vec(),
                projected: column_grants::projected_collections(grants),
            },
            end,
            reading: match until_current {
                true => Reading::ToTheEnd,
                false => Reading::On {
                    caught_up: false,
                    woke: false,
                },
            },
            ids: IdWatch {
                keyed_tables: keyed_tables.to_vec(),
                delivered: id_types,
                first: None,
                warned: false,
            },
            clock,
            opened,
        };
        if is_fresh
            && let Some(ckpt) = checkpoint
            && let Some(token) = this.stream.driver.resume_token().or(from)
        {
            let pos = encode_resume_token(&token, (0, 0))?;
            this.checkpoint_of(&pos).save(ckpt)?;
            log::warn!(target: "rivet::source::mongo::cdc",
                "mongodb cdc: no checkpoint at `{}` — anchoring the resume token at the \
                 CURRENT oplog position, so anything written before now is NOT captured. \
                 On a first run that is expected. If this checkpoint existed before, it \
                 was deleted or the config moved: a RELATIVE `cdc.checkpoint:` is \
                 resolved against the CONFIG FILE's directory, so the path above is \
                 where rivet looked, and the changes since it was written are gone from \
                 this stream. {}",
                ckpt.display(),
                crate::source::cdc::checkpoint_identity::RECOVER
            );
        }
        Ok(this)
    }

    /// The stream's current resume token as a position stamped `at`.
    fn position_at(&self, at: (u64, u64)) -> Option<Position> {
        self.stream
            .driver
            .resume_token()
            .and_then(|t| encode_resume_token(&t, at).ok())
    }

    /// The next event of the oplog, or `None` once the drain is over or a stream that reads on pauses; `waiting` is since when a drain is short of its bound.
    fn next_event(
        &mut self,
        waiting: &mut Option<std::time::Instant>,
    ) -> Option<Result<StoredEvent>> {
        match self.reading {
            Reading::ToTheEnd => self.next_to_the_end(waiting),
            Reading::On { caught_up, woke } => self.next_on(caught_up, woke),
            Reading::Over(_) => None,
        }
    }

    /// The next event of a stream that reads on, `None` when it pauses: before each event but the first, and at an empty batch.
    fn next_on(&mut self, caught_up: bool, woke: bool) -> Option<Result<StoredEvent>> {
        if woke {
            self.reading = Reading::On {
                caught_up,
                woke: false,
            };
            return None;
        }
        let stream = &mut self.stream.driver;
        let read = self.session.block_on(async { stream.next_if_any().await });
        let at_end = match &read {
            Ok(Some(cse)) => self.end.passed_by(cse.cluster_time),
            Ok(None) => self.end.reached(read_to(stream).as_deref()),
            Err(_) => false,
        };
        let woke = matches!(read, Ok(Some(_)));
        self.reading = Reading::after([caught_up, at_end], woke, stream.is_alive());
        read.map_err(diagnose_stream_error).transpose()
    }

    /// The next event of a bounded drain, `None` at the end of the oplog at open, after which nothing is read.
    fn next_to_the_end(
        &mut self,
        waiting: &mut Option<std::time::Instant>,
    ) -> Option<Result<StoredEvent>> {
        let (stream, bound) = (&mut self.stream.driver, &self.end);
        loop {
            match self.session.block_on(async { stream.next_if_any().await }) {
                Ok(Some(cse)) if past_time_bound(true, cse.cluster_time, bound.at) => {
                    self.reading = seeded!(
                        "mongo-cdc-reads-on-past-a-change-it-left",
                        Reading::ToTheEnd,
                        Reading::Over(None)
                    );
                    return None;
                }
                Ok(Some(cse)) => return Some(Ok(cse)),
                Ok(None) if bound.ends_at(read_to(stream).as_deref(), waiting) => break,
                Ok(None) => {}
                Err(e) => return Some(Err(diagnose_stream_error(e))),
            }
        }
        self.reading = self.over_here();
        None
    }

    /// The end of a stream that handed out every change up to its current token.
    fn over_here(&self) -> Reading {
        Reading::Over(self.position_at((self.clock.ct, self.clock.ord)))
    }
}

/// The `_data` of the resume token `stream` read up to.
fn read_to(stream: &DriverStream<StoredEvent>) -> Option<String> {
    stream
        .resume_token()
        .and_then(|t| serde_json::to_value(&t).ok())
        .as_ref()
        .and_then(token_data)
}

/// The end of the oplog of a run opened now over `target`; a bounded one is refused when the server names no cluster time.
fn open_bound(
    session: &MongoSession,
    db_name: &str,
    target: Option<String>,
    until_current: bool,
) -> Result<OpenBound> {
    let (operation_time, sharded, probe_err) = session.block_on(async {
        match server_identity(session.client(), db_name).await {
            Ok(d) => (d.get_timestamp("operationTime").ok(), is_mongos(&d), None),
            Err(e) => (None, false, Some(e.to_string())),
        }
    });
    Ok(OpenBound {
        target,
        at: until_current_bound(until_current, operation_time, probe_err)?,
        floor: token_floor(operation_time, sharded),
    })
}

/// Pin the resume anchor at the CURRENT oplog position (a first-run open with no prior checkpoint).
pub(crate) fn pin_checkpoint_at_current(
    url: &str,
    tls: Option<&TlsConfig>,
    checkpoint: &std::path::Path,
) -> Result<()> {
    MongoChangeStream::open(
        url,
        tls,
        Some(checkpoint),
        DocumentText::default(),
        DrainMode::Continuous,
        &[],
        &[],
        None,
    )
    .map(|_| ())
}

/// The `configured` collections `present` does not list, by the rule an event is matched to a table.
fn absent_collections<'a>(
    configured: &'a [String],
    present: &[String],
    db_name: &str,
) -> Vec<&'a str> {
    let engine = crate::config::SourceType::Mongo;
    configured
        .iter()
        .filter(|c| {
            !present
                .iter()
                .any(|p| crate::source::cdc::sink::table_matches(engine, c, db_name, p))
        })
        .map(String::as_str)
        .collect()
}

/// Why no change event ever names the object of a `listCollections` row, as what it is and what to do instead; `None` for a collection.
fn never_named(listed: &Document) -> Option<(String, String)> {
    const BATCH: &str = "export it with `mode: full`";
    let kind = listed.get_str("type").unwrap_or_default();
    if kind == "view" {
        let under = listed
            .get_document("options")
            .and_then(|o| o.get_str("viewOn"))
            .unwrap_or_default();
        return Some((
            format!("a view: a change is logged under the collection, `{under}`, never the view"),
            format!("Set `table:` to `{under}`, or {BATCH}"),
        ));
    }
    if kind == "timeseries" {
        return Some((
            "a time series collection: MongoDB has no change stream for one".to_string(),
            format!("Take it out of this export and {BATCH}"),
        ));
    }
    name_of(listed).starts_with("system.").then(|| {
        (
            "a collection of the server itself: a change stream leaves it out".to_string(),
            "Set `table:` to a collection of your own".to_string(),
        )
    })
}

/// The name of a `listCollections` row.
fn name_of(listed: &Document) -> &str {
    listed.get_str("name").unwrap_or_default()
}

/// The collections the database lists; `None` for a login that may not list them.
fn listed_collections(session: &MongoSession) -> Result<Option<Vec<Document>>> {
    let db = session.client().database(session.db());
    let rows = session.block_on(async {
        let listed = db.list_collections().await?.with_type::<Document>();
        listed.try_collect::<Vec<_>>().await
    });
    match rows {
        Ok(mut rows) => {
            rows.sort_by(|a, b| name_of(a).cmp(name_of(b)));
            Ok(Some(rows))
        }
        Err(e) if is_unauthorized(&e) => Ok(None),
        Err(e) => Err(e).mongo(),
    }
}

/// Refuse a configured name whose changes no event carries: the stream would stay empty and succeed.
fn refuse_unnamed_captures(configured: &[String], listed: &[Document], db: &str) -> Result<()> {
    let engine = crate::config::SourceType::Mongo;
    for table in configured {
        let why = listed
            .iter()
            .find(|row| crate::source::cdc::sink::table_matches(engine, table, db, name_of(row)))
            .and_then(never_named);
        if let Some((what, instead)) = seeded!("mongo-cdc-over-a-view-stays-empty", None, why) {
            return Err(crate::source::cdc::never_followed(
                "mongodb", table, &what, &instead,
            ));
        }
    }
    Ok(())
}

/// Refuse a captured collection the database does not hold, unless the log after `resumed` tells it was removed: then the drain refuses it by that.
fn refuse_absent_collections(
    session: &MongoSession,
    (url, tls): (&str, Option<&TlsConfig>),
    configured: &[String],
    resumed: Option<&Position>,
) -> Result<()> {
    if configured.is_empty() {
        return Ok(());
    }
    let Some(listed) = listed_collections(session)? else {
        return Ok(());
    };
    let db = session.db();
    refuse_unnamed_captures(configured, &listed, db)?;
    let present: Vec<String> = listed.iter().map(|row| name_of(row).to_string()).collect();
    let absent = absent_collections(configured, &present, db);
    let told = |from: &Position| refuse_a_removed_capture(url, tls, from, configured).is_err();
    if absent.is_empty() || resumed.is_some_and(told) {
        return Ok(());
    }
    seeded!(
        "mongo-cdc-absent-collection-passes",
        Ok(()),
        Err(crate::error::coded(
            codes::SOURCE_COLLECTION_NOT_FOUND,
            format!(
                "mongodb cdc: {absent:?} does not exist in database `{db}`, which holds \
                 {present:?}, so no change to it can be captured. Fix `table:` or `tables:` in the \
                 export, or create the collection first (`db.createCollection`, or its first \
                 write), then re-run."
            ),
        ))
    )
}

/// Refuse the collections of a stream not opened yet, which resumes at `resumed`, as [`MongoChangeStream::open`] refuses them.
pub(crate) fn refuse_absent_captures(
    url: &str,
    tls: Option<&TlsConfig>,
    configured: &[String],
    resumed: Option<&Position>,
) -> Result<()> {
    let session = MongoSession::connect(url, tls)?;
    refuse_absent_collections(&session, (url, tls), configured, resumed)
}

/// What a MongoDB CDC run actually delivers.
pub(crate) struct MongoCdcCapability {
    pub server_version: String,
    pub major: u32,
    pub deployment: Deployment,
}

impl MongoCdcCapability {
    /// The pre-image request the stream may carry.
    pub(crate) fn before_image_request(&self) -> Option<FullDocumentBeforeChangeType> {
        seeded!(
            "mongo-sharded-cdc-requests-pre-images-below-6-0",
            Some(FullDocumentBeforeChangeType::WhenAvailable),
            (self.major == 0 || self.major >= 6)
                .then_some(FullDocumentBeforeChangeType::WhenAvailable)
        )
    }

    /// Log the capture tier: at info from 6.0, at warn below it.
    fn log_tier(&self) {
        if self.major >= 6 {
            log::info!(target: "rivet::source::mongo::cdc",
                "mongodb cdc: server {} — capture tier: {}",
                self.server_version,
                self.tier()
            );
        } else {
            log::warn!(target: "rivet::source::mongo::cdc",
                "mongodb cdc: server {} — capture tier: {}",
                self.server_version,
                self.tier()
            );
        }
    }

    /// One-line fidelity declaration for the log / `doctor`.
    pub(crate) fn tier(&self) -> &'static str {
        if self.major >= 6 {
            seeded!(
                "mongo-cdc-tier-claims-a-refusal",
                "full-image-capable (6.0+) — DELETE pre-images ride when \
                 changeStreamPreAndPostImages is enabled; an UPDATE's document is a \
                 current-state lookup, so a document deleted after the change has none \
                 and rivet refuses that event rather than writing NULL",
                "full-image-capable (6.0+) — DELETE pre-images ride when \
                 changeStreamPreAndPostImages is enabled; an UPDATE's document is a \
                 current-state lookup, NULL when the document is gone: that update row \
                 carries a NULL `document` and a delete in the same run supersedes it \
                 (a delete in a later run leaves (_id, NULL) as current state until the \
                 next run; a drop or rename of a captured collection after the update \
                 stops the run with RIVET_SOURCE_CDC_TRUNCATED, but a rename that moves \
                 another collection onto a captured name with dropTarget is not detected)"
            )
        } else {
            "current-state (UpdateLookup) — update documents are current-state lookups \
             (not point-in-time) and deletes carry _id only; an update whose document \
             is gone carries a NULL `document` and a delete in the same run supersedes \
             it (a delete in a later run leaves (_id, NULL) until the next run; a \
             drop or rename of a captured collection after the update stops the run \
             with RIVET_SOURCE_CDC_TRUNCATED, but a rename that moves another \
             collection onto a captured name with dropTarget is not detected); upgrade \
             to 6.0+ for DELETE pre-images"
        }
    }
}

/// Probe the server version and the deployment on an existing session.
fn probe_capability_on(session: &MongoSession) -> MongoCdcCapability {
    session.block_on(async {
        let db = session.client().database(session.db());
        let version = db
            .run_command(doc! { "buildInfo": 1 })
            .await
            .ok()
            .and_then(|d| d.get_str("version").ok().map(str::to_string))
            .unwrap_or_else(|| "unknown".to_string());
        let major = version
            .split('.')
            .next()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let deployment = server_identity(session.client(), session.db())
            .await
            .map_or(Deployment::Standalone, |hello| Deployment::of(&hello));
        MongoCdcCapability {
            server_version: version,
            major,
            deployment,
        }
    })
}

/// Connect + probe (for `rivet doctor` — a fresh connection).
pub(crate) fn probe_capability(url: &str, tls: Option<&TlsConfig>) -> Result<MongoCdcCapability> {
    let session = MongoSession::connect(url, tls)?;
    Ok(probe_capability_on(&session))
}

/// The `_id` the document of an update holds where it is written otherwise than in the `key` of the change: `1` replaced by `1.0` is one `_id` to MongoDB and two texts.
fn respelled_id(
    key: Option<&mongodb::bson::Bson>,
    document: Option<&mongodb::bson::RawDocumentBuf>,
) -> Result<Option<mongodb::bson::Bson>> {
    let Some(held) = document.map(mongo::stored_id).transpose()?.flatten() else {
        return Ok(None);
    };
    Ok(seeded!(
        "mongo-respelled-id-leaves-its-row",
        None,
        (id_to_string(Some(&held)) != id_to_string(key)).then_some(held)
    ))
}

/// Map one driver change event to the canonical [`ChangeEvent`] (JSON-blob image, with the type of the `_id` when `typed`).
fn to_change_event(
    cse: StoredEvent,
    text: DocumentText,
    db_name: &str,
    stamp: (u64, u64),
    typed: bool,
) -> Result<ChangeEvent> {
    #[expect(clippy::wildcard_enum_match_arm)]
    let op = match cse.operation_type {
        OperationType::Insert => ChangeOp::Insert,
        OperationType::Update | OperationType::Replace => ChangeOp::Update,
        OperationType::Delete => ChangeOp::Delete,
        other => crate::rivet_bail!(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            "mongodb cdc: change operation {other:?} is collection/cluster level (drop, rename, \
             invalidate), not a row change — rivet streams document changes only"
        ),
    };
    let table = cse
        .ns
        .as_ref()
        .and_then(|n| n.coll.clone())
        .unwrap_or_default();

    let document_key = cse.key()?;
    let key = document_key.as_ref().and_then(|dk| dk.get("_id"));
    let respelled = match op {
        ChangeOp::Update => respelled_id(key, cse.full_document.as_ref())?,
        ChangeOp::Insert | ChangeOp::Delete => None,
    };
    let key_cells = |id: Option<&mongodb::bson::Bson>| {
        let mut cells = vec![RivetValue::Bytes(id_to_string(id).into_bytes())];
        if typed {
            cells.push(RivetValue::Bytes(id_types::type_alias(id).into()));
        }
        cells
    };
    let mut image = key_cells(respelled.as_ref().or(key));

    let doc_source = if op.values_live_in_before()
        && seeded!("mongo-cdc-delete-without-its-pre-image", false, true)
    {
        cse.full_document_before_change.as_ref()
    } else {
        cse.full_document.as_ref()
    };
    image.push(match doc_source {
        Some(d) => RivetValue::Bytes(
            readable(d, Reader::Changes(cse.collection()), text.render(d))?.into_bytes(),
        ),
        None => RivetValue::Null,
    });
    let names = if typed {
        &TYPED_IMAGE_NAMES
    } else {
        &IMAGE_NAMES
    };
    let (before, after) = if op.values_live_in_before() {
        (Some(image), None)
    } else {
        let left = respelled.as_ref().map(|_| {
            let mut row = key_cells(key);
            row.push(RivetValue::Null);
            row
        });
        (left, Some(image))
    };

    let mut ev = ChangeEvent {
        op,
        schema: db_name.to_string(),
        table,
        before,
        after,
        position: encode_resume_token(&cse.id, stamp)?,
        committed: false,
        image_names: Some(std::sync::Arc::clone(names)),
        seq: 0,
        poison: None,
        row_id: None,
        before_names: None,
        before_poison: None,
        image_labels: None,
        image_types: None,
    };
    crate::source::cdc::TxnFramer::single_event_commit(&mut ev);
    Ok(ev)
}

/// Turn a change-stream error into one an operator can act on.
pub(crate) fn error_names_its_own_cause(e: &anyhow::Error) -> bool {
    let text = format!("{e:#}");
    text.contains("16 MB BSON limit")
}

/// What an operator reads when the server is a standalone, which serves no change stream.
const STANDALONE_MESSAGE: &str = "mongodb cdc: this MongoDB server is a standalone, and MongoDB serves \
     change streams only on a replica set or a sharded cluster (server error 40573). Point `url:` at \
     a replica-set member or a mongos, or run this server as a one-member replica set (`--replSet` \
     and `rs.initiate()`); a standalone can still be exported with `mode: full`.";

/// Does this driver error text say the server is not a replica set (error 40573)?
fn names_standalone(text: &str) -> bool {
    text.contains("Location40573") || text.contains("only supported on replica sets")
}

/// Does this driver error text name an OVERSIZED change event?
fn names_oversize_event(text: &str) -> bool {
    text.contains("BSONObjectTooLarge") || text.contains("BSONObj size")
}

/// Whether this driver error text names a resume token the oplog no longer holds (server error 286).
fn names_history_lost(text: &str) -> bool {
    text.contains("ChangeStreamHistoryLost")
}

/// Refuse a resume token the oplog rolled past.
pub(crate) fn history_lost_message(server_said: &str) -> String {
    format!(
        "mongodb cdc: the oplog no longer holds the checkpoint's resume token — it rolled past \
         the checkpoint, and the changes between the token and the oldest oplog entry are no \
         longer in the log (server error: {server_said}). {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

fn diagnose_stream_error(e: mongodb::error::Error) -> anyhow::Error {
    let text = e.to_string();
    if is_unauthorized(&e) {
        return crate::source::cdc::log_unreadable("mongodb", &text, MONGO_CDC_HINT);
    }
    if names_history_lost(&text) {
        return crate::source::cdc::checkpoint_identity::log_gap(history_lost_message(&text));
    }
    if names_standalone(&text) {
        return seeded!(
            "mongo-standalone-uncoded",
            anyhow::Error::uncoded_of(&MONGO, e),
            anyhow::Error::new(crate::error::CodedError::new(
                crate::error::codes::SOURCE_CDC_PREREQUISITE,
                STANDALONE_MESSAGE,
            ))
        );
    }
    if names_oversize_event(&text) {
        return crate::source::cdc::checkpoint_identity::undecodable(format!(
            "mongodb cdc: a single change event exceeds MongoDB's 16 MB BSON limit, though \
             rivet asks the server for one image of the document, its key and the envelope \
             only. This is not a setup problem and it does not clear on retry: the run stops \
             at the same event every time. Recovery is a re-baseline, whose snapshot reads \
             the document and not the event. {} Deleting the checkpoint WITHOUT the baseline \
             re-anchors at NOW and drops the change with nothing standing in for it. Server \
             error: {text}",
            crate::source::cdc::checkpoint_identity::RECOVER
        ));
    }
    anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MONGO, e)
}

/// Record the first `_id` bracket of the stream and report true when a later event differs and no warning was given yet.
fn hetero_should_warn(first: &mut Option<Option<u8>>, warned: bool, bracket: Option<u8>) -> bool {
    if warned {
        return false;
    }
    match *first {
        None => {
            *first = Some(bracket);
            false
        }
        Some(seen) => seen != bracket,
    }
}

/// An event that routes to no table and carries no row, whose position moves the checkpoint past `cse`.
fn boundary_marker(cse: &StoredEvent, stamp: (u64, u64)) -> Result<ChangeEvent> {
    let mut ev = ChangeEvent {
        op: ChangeOp::Update,
        schema: String::new(),
        table: String::new(),
        before: None,
        after: None,
        position: encode_resume_token(&cse.id, stamp)?,
        committed: false,
        image_names: None,
        seq: 0,
        poison: None,
        row_id: None,
        before_names: None,
        before_poison: None,
        image_labels: None,
        image_types: None,
    };
    crate::source::cdc::TxnFramer::single_event_commit(&mut ev);
    Ok(ev)
}

impl Waiting for MongoChangeStream {
    fn caught_up(&self) -> bool {
        matches!(
            self.reading,
            Reading::On {
                caught_up: true,
                ..
            }
        )
    }

    /// End at the resume token the stream read up to.
    fn stop(&mut self) -> Result<()> {
        self.reading = self.over_here();
        Ok(())
    }
}

impl ChangeStream for MongoChangeStream {
    fn waiting(&mut self) -> Option<&mut dyn Waiting> {
        matches!(self.reading, Reading::On { .. }).then_some(self)
    }

    fn engine(&self) -> crate::config::SourceType {
        crate::config::SourceType::Mongo
    }

    fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
        None
    }

    fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
        let mut waiting = None;
        loop {
            let cse = match self.next_event(&mut waiting)? {
                Ok(cse) => cse,
                Err(e) => return Some(Err(e)),
            };
            match classify_op(&cse.operation_type) {
                OpClass::Row => {
                    let admitted = self.ids.admit(&cse).and_then(|typed| {
                        stamp_event(&mut self.clock, cse.cluster_time).map(|stamp| (stamp, typed))
                    });
                    return Some(
                        admitted.and_then(|(stamp, typed)| self.capture.deliver(cse, stamp, typed)),
                    );
                }
                OpClass::Skip => {
                    let Capture {
                        db_name, tables, ..
                    } = &self.capture;
                    if let Err(e) = refuse_a_ddl_event(&cse, db_name, tables) {
                        return Some(Err(e));
                    }
                }
                OpClass::Invalidate => return Some(Err(invalidated())),
            }
        }
    }

    fn checkpoint_of(&self, position: &Position) -> Position {
        Position::new(self.ids.delivered.stamp_checkpoint(position.json().clone()))
    }

    fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
        Ok(crate::source::cdc::RowImage::Whole)
    }

    fn retention_warnings(&mut self) -> Vec<String> {
        vec![]
    }

    fn ack(&mut self, _position: &Position) -> Result<()> {
        Ok(())
    }

    fn opened_keys(&self) -> &OpenedKeys {
        &self.opened
    }

    fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
        None
    }

    /// The three columns of a collection whose rows carry the type of each `_id`; any other is read whole.
    fn readable_columns(&self, configured: &str) -> Option<ReadableColumns> {
        let whole = crate::sql::TableName::written(configured).select_all();
        let select = self.ids.delivered.typed_read(configured, &whole)?;
        Some(ReadableColumns {
            columns: TYPED_IMAGE_NAMES.to_vec(),
            select,
            unreadable: Vec::new(),
        })
    }

    fn drained_frontier(&self) -> Option<Position> {
        match &self.reading {
            Reading::Over(at) => at
                .clone()
                .filter(|_| seeded!("quiet-source-leaves-the-checkpoint-behind", false, true)),
            Reading::ToTheEnd | Reading::On { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    /// A server that answers neither identity command is an error, not an empty identity.
    #[test]
    fn a_server_that_does_not_answer_has_no_identity() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let answer = runtime.block_on(async {
            let client =
                mongodb::Client::with_uri_str("mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=50")
                    .await
                    .unwrap();
            server_identity(&client, "shop").await
        });
        assert!(answer.is_err(), "{answer:?}");
    }

    /// Three pure decisions a mutation run over this file found ungraded.
    #[test]
    fn only_a_ddl_on_a_captured_collection_is_refused() {
        let cap = ["orders".to_string()];
        let r = |op, coll| ddl_removes_a_capture(&op, coll, "shop", &cap);
        assert!(r(OperationType::Drop, Some("orders")));
        assert!(r(OperationType::Rename, Some("orders")));
        assert!(
            !r(OperationType::Drop, Some("audit_log")),
            "another collection's drop is skipped"
        );
        assert!(
            r(OperationType::Drop, None) && r(OperationType::Rename, None),
            "a removal that names no collection may be of a captured one"
        );
        assert!(r(OperationType::DropDatabase, None));
        assert!(
            !r(OperationType::Insert, Some("orders")),
            "a row change is not DDL"
        );
        assert!(
            ddl_removes_a_capture(&OperationType::Drop, Some("x"), "shop", &[]),
            "capture-all owns every collection"
        );
    }

    /// A rename onto a captured collection is refused by the name it takes; one between others is read past.
    #[test]
    fn a_rename_onto_a_captured_collection_is_refused() {
        let cap = ["orders".to_string()];
        let r = |op, to| ddl_refusal(&op, Some("staging"), to, "shop", &cap);
        let why = r(OperationType::Rename, Some(("shop", "orders"))).unwrap();
        assert!(
            why.contains("`shop.staging` was renamed onto the captured collection `shop.orders`"),
            "{why}"
        );
        assert_eq!(r(OperationType::Rename, Some(("shop", "archive"))), None);
        assert_eq!(r(OperationType::Rename, Some(("other", "orders"))), None);
        assert_eq!(r(OperationType::Rename, None), None);
        assert_eq!(r(OperationType::Insert, Some(("shop", "orders"))), None);
        let away = ddl_refusal(&OperationType::Rename, Some("orders"), None, "shop", &cap);
        assert!(away.unwrap().contains("was removed by `Rename`"));
    }

    #[test]
    fn op_classification_delete_framing_and_the_diagnosis_check_all_answer() {
        for op in [
            OperationType::Insert,
            OperationType::Update,
            OperationType::Replace,
            OperationType::Delete,
        ] {
            assert_eq!(
                classify_op(&op),
                OpClass::Row,
                "{op:?} carries a row — classifying it Skip drops the change while \
                 the run still exits 0"
            );
        }
        assert_eq!(
            classify_op(&OperationType::Invalidate),
            OpClass::Invalidate,
            "an invalidate ends the stream's validity; treating it as Skip keeps \
             reading from a cursor the server has abandoned"
        );
        assert_eq!(classify_op(&OperationType::Drop), OpClass::Skip);
        assert_eq!(classify_op(&OperationType::DropDatabase), OpClass::Skip);
        assert_eq!(classify_op(&OperationType::Rename), OpClass::Skip);

        assert!(
            error_names_its_own_cause(&test_anyhow!(
                "change stream event exceeded the 16 MB BSON limit"
            )),
            "an error that already names its own cause must suppress the generic \
             hint — burying it is what sent an operator to check a topology that \
             was fine"
        );
        assert!(
            !error_names_its_own_cause(&test_anyhow!("connection refused")),
            "an opaque driver error needs the setup hint; suppressing it there \
             leaves the operator with nothing actionable"
        );
    }

    /// The oversize predicate recognises EITHER spelling, and the capability string tells the truth about the version it describes.
    #[test]
    fn a_standalone_server_is_named_by_either_spelling_of_40573() {
        assert!(cdc::names_standalone(
            "Kind: Command failed: Error code 40573 (Location40573): The $changeStream stage \
             is only supported on replica sets, labels: {}"
        ));
        assert!(cdc::names_standalone("Error code 40573 (Location40573)"));
        assert!(cdc::names_standalone(
            "The $changeStream stage is only supported on replica sets"
        ));
        assert!(!cdc::names_standalone(
            "Kind: Command failed: Error code 286 (ChangeStreamHistoryLost)"
        ));
        assert!(cdc::STANDALONE_MESSAGE.contains("`mode: full`"));
    }

    /// Error 286 by its code name is a log gap, worded as one and ending in the re-baseline remedy.
    #[test]
    fn a_lost_change_stream_history_is_named_and_worded_as_a_log_gap() {
        const LOST: &str = "Kind: Command failed: Error code 286 (ChangeStreamHistoryLost): \
                            Resume of change stream was not possible, as the resume point may \
                            no longer be in the oplog., labels: {}";
        assert!(cdc::names_history_lost(LOST));
        assert!(!cdc::names_history_lost(
            "Kind: Command failed: Error code 40573 (Location40573): The $changeStream stage \
             is only supported on replica sets"
        ));
        assert_eq!(
            cdc::history_lost_message(LOST),
            format!(
                "mongodb cdc: the oplog no longer holds the checkpoint's resume token — it \
                 rolled past the checkpoint, and the changes between the token and the oldest \
                 oplog entry are no longer in the log (server error: {LOST}). {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            )
        );
    }

    #[test]
    fn the_oversize_predicate_and_the_capability_string_say_what_they_mean() {
        assert!(cdc::names_oversize_event(
            "Executor error during getMore :: caused by :: BSONObj size: 18874897 is invalid"
        ));
        assert!(cdc::names_oversize_event(
            "PlanExecutor error during aggregation :: BSONObjectTooLarge"
        ));
        assert!(
            !cdc::names_oversize_event("not authorized on db to execute command"),
            "an unrelated error must NOT be diagnosed as oversize — that would send \
             an operator to shrink documents over a permissions problem"
        );

        let cap = |major: u32| cdc::MongoCdcCapability {
            server_version: format!("{major}.0.0"),
            major,
            deployment: cdc::Deployment::ReplicaSet,
        };
        let six = cap(6);
        let five = cap(5);
        assert!(
            six.tier().contains("6.0+") && six.tier().to_uppercase().contains("DELETE"),
            "6.0+ must declare what actually rides — DELETE pre-images, not update \
             ones, which the decode never consults: {}",
            six.tier()
        );
        assert!(
            five.tier().contains("UpdateLookup"),
            "and below 6.0 it must say the post-images are current-state: {}",
            five.tier()
        );
        assert_ne!(
            six.tier(),
            five.tier(),
            "the two tiers must not render identically, or the declaration carries \
             no information about the server it describes"
        );
    }

    /// The pre-image request goes out from 6.0 and when the version is unprobed, never below 6.0.
    #[test]
    fn the_pre_image_request_follows_the_server_version() {
        let req = |version: &str, major: u32| {
            cdc::MongoCdcCapability {
                server_version: version.to_string(),
                major,
                deployment: cdc::Deployment::ReplicaSet,
            }
            .before_image_request()
        };
        for (version, major) in [("4.4.30", 4), ("5.0.33", 5)] {
            assert!(
                req(version, major).is_none(),
                "{version} has no pre-image to ask for"
            );
        }
        for (version, major) in [("6.0.0", 6), ("7.0.37", 7), ("8.0.13", 8), ("unknown", 0)] {
            assert!(
                matches!(
                    req(version, major),
                    Some(mongodb::options::FullDocumentBeforeChangeType::WhenAvailable)
                ),
                "{version} keeps the WhenAvailable request"
            );
        }
    }

    use crate::source::mongo::cdc;
    use crate::source::mongo::cdc::{
        BOUND_WAIT_CEILING, Deployment, OpClass, bound_unmet, classify_op, ddl_refusal,
        ddl_removes_a_capture, decode_resume_token, error_names_its_own_cause, idle_poll_stops,
        is_mongos, past_time_bound, server_identity, token_floor, token_reached_bound, token_time,
        until_current_bound, was_read,
    };
    use mongodb::bson::{Document, doc};
    use mongodb::change_stream::event::OperationType;
    use serde_json::json;

    /// The exact input libFuzzer crashed on (nightly Fuzz, run 31998520492, 2026-08-17).
    #[test]
    fn decode_resume_token_survives_foreign_keys_beside_data() {
        let raw = r##"{"rz~tt":"t'" ,    "/":{"":{"":{"":{"t":{}}}}},   " t":"t'" ,    "RRRRRRRRRRRRRRRRRRRRRRRRRRRRRRRRR   ~vrtt":"t'" ,    "_data":"8" ,    " jjjjjjjjjjjr~tt":    "_data'" ,    "   rt":" E" }"##;
        let v: serde_json::Value = serde_json::from_str(raw).expect("corpus input is valid JSON");
        let token = decode_resume_token(&v)
            .expect("a `_data` string is a resume token whatever else the file carries");
        let round: serde_json::Value = serde_json::to_value(&token).unwrap();
        assert_eq!(round.get("_data").and_then(|d| d.as_str()), Some("8"));
    }

    /// The `rt` branch is the SIBLING of the `_data` one and was never fuzzed past the hex gate.
    #[test]
    fn decode_resume_token_does_not_panic_on_wellformed_bson_of_the_wrong_shape() {
        let mut doc = Document::new();
        doc.insert("x", mongodb::bson::doc! { "y": 1i32 });
        let mut buf = Vec::new();
        doc.to_writer(&mut buf).unwrap();
        let hex: String = buf.iter().map(|b| format!("{b:02x}")).collect();
        let _ = decode_resume_token(&json!({ "rt": hex }));
    }

    #[test]
    fn decode_resume_token_rejects_malformed_shapes_without_panicking() {
        for bad in [
            json!({"rt": {}}),
            json!({"rt": 5}),
            json!({"_data": {}}),
            json!({"_data": 7}),
            json!({}),
            json!([]),
            json!("scalar"),
        ] {
            assert!(
                decode_resume_token(&bad).is_err(),
                "malformed resume token must be a clean Err, not a panic: {bad}"
            );
        }
    }

    /// #161: Mongo's until_current stop rules as pure transitions, both directions each.
    #[test]
    fn idle_poll_stops_both_directions() {
        let at = |time, increment| Some(mongodb::bson::Timestamp { time, increment });
        let now = std::time::Duration::ZERO;
        let past = "82000000640000000A";
        let bound_met = at(100, 10);
        assert!(idle_poll_stops(Some(past), Some("81"), bound_met, now));
        assert!(idle_poll_stops(Some(past), Some("81"), at(100, 9), now));
        assert!(idle_poll_stops(Some(past), Some("81"), None, now));
        assert!(idle_poll_stops(None, None, bound_met, now));
        assert!(idle_poll_stops(Some(past), None, bound_met, now));
        assert!(!idle_poll_stops(Some(past), Some("81"), at(100, 11), now));
        assert!(!idle_poll_stops(Some(past), Some("81"), at(101, 0), now));
        assert!(!idle_poll_stops(Some("81"), Some(past), bound_met, now));
        assert!(!idle_poll_stops(Some(past), Some(past), bound_met, now));
        assert!(!idle_poll_stops(None, Some(past), bound_met, now));
    }

    /// A token that never reaches the bound ends the drain once the ceiling has passed, and never before.
    #[test]
    fn a_token_that_never_reaches_the_bound_stops_the_drain_at_the_ceiling() {
        let at = |time, increment| Some(mongodb::bson::Timestamp { time, increment });
        let secs = std::time::Duration::from_secs;
        let past = "82000000640000000A";
        let never = at(101, 0);
        assert!(!idle_poll_stops(Some(past), Some("81"), never, secs(0)));
        assert!(!idle_poll_stops(Some(past), Some("81"), never, secs(119)));
        assert!(idle_poll_stops(
            Some(past),
            Some("81"),
            never,
            BOUND_WAIT_CEILING
        ));
        assert!(idle_poll_stops(Some(past), Some("81"), never, secs(3600)));
        assert!(!idle_poll_stops(Some("81"), Some(past), never, secs(3600)));
        assert!(!idle_poll_stops(None, Some(past), never, secs(3600)));
        assert_eq!(BOUND_WAIT_CEILING, secs(120));
        assert!(bound_unmet(Some(past), Some("81"), never));
        assert!(!bound_unmet(Some(past), Some("81"), at(100, 10)));
        assert!(!bound_unmet(Some(past), Some("81"), None));
        assert!(!bound_unmet(Some("81"), Some(past), never));
        assert!(!bound_unmet(Some(past), Some(past), never));
        assert!(!bound_unmet(None, Some(past), never));
        assert!(!bound_unmet(Some(past), None, never));
    }

    /// Only a `mongos` answer marks the connection as sharded.
    #[test]
    fn only_a_mongos_hello_marks_the_connection_sharded() {
        use mongodb::bson::doc;
        assert!(is_mongos(&doc! { "msg": "isdbgrid", "ok": 1 }));
        assert!(!is_mongos(
            &doc! { "isWritablePrimary": true, "setName": "rs0", "ok": 1 }
        ));
        assert!(!is_mongos(&doc! { "msg": "other" }));
        assert!(!is_mongos(&doc! {}));
    }

    /// A sharded drain stops only on a token past the bound's own tick; a replica set stops at it.
    #[test]
    fn a_sharded_drain_needs_a_token_past_the_bound_tick() {
        let at = |time, increment| Some(mongodb::bson::Timestamp { time, increment });
        let bound = at(100, 10);
        assert_eq!(token_floor(bound, false), bound);
        assert_eq!(token_floor(bound, true), at(100, 11));
        assert_eq!(token_floor(at(100, u32::MAX), true), at(101, 0));
        assert_eq!(token_floor(None, true), None);
        assert_eq!(token_floor(None, false), None);
        let at_bound = "82000000640000000A";
        assert!(idle_poll_stops(
            Some(at_bound),
            Some("81"),
            token_floor(bound, false),
            std::time::Duration::ZERO
        ));
        assert!(!idle_poll_stops(
            Some(at_bound),
            Some("81"),
            token_floor(bound, true),
            std::time::Duration::ZERO
        ));
        assert!(idle_poll_stops(
            Some("82000000640000000B"),
            Some("81"),
            token_floor(bound, true),
            std::time::Duration::ZERO
        ));
        assert!(bound_unmet(
            Some(at_bound),
            Some("81"),
            token_floor(bound, true)
        ));
    }

    /// A token whose clusterTime is below the open-time bound has not drained the backlog, whatever it compares to the target.
    #[test]
    fn a_token_below_the_open_time_bound_has_not_reached_it() {
        let at = |time, increment| Some(mongodb::bson::Timestamp { time, increment });
        let token = "826AE5B2FD000000EC2B042C01002B026E5A1004";
        assert!(token_reached_bound(token, at(0x6AE5B2FD, 0xEC)));
        assert!(!token_reached_bound(token, at(0x6AE5B2FD, 0xED)));
        assert!(!token_reached_bound(token, at(0x6AE5B2FE, 0)));
        assert!(token_reached_bound(token, None));
        assert!(token_reached_bound("not-a-token", at(1, 0)));
        assert!(token_reached_bound("82", at(1, 0)));
    }

    /// `until_current` must REFUSE without its bound, and only then.
    #[test]
    fn until_current_refuses_when_the_cluster_time_bound_is_unavailable() {
        use mongodb::bson::Timestamp;
        let ts = Timestamp {
            time: 1_700_000_000,
            increment: 3,
        };

        assert_eq!(
            until_current_bound(true, Some(ts), None).unwrap(),
            Some(ts),
            "the ordinary case must pass the bound through untouched"
        );
        assert_eq!(
            until_current_bound(false, None, None).unwrap(),
            None,
            "`until_current: false` streams forever by design and needs no ceiling"
        );
        assert_eq!(
            until_current_bound(false, Some(ts), None).unwrap(),
            None,
            "the daemon must not carry a bound even when one is available — a stray \
             ceiling would end a stream that is supposed to run continuously"
        );

        let err = until_current_bound(true, None, None)
            .expect_err("a bounded run with no ceiling must refuse, not run forever")
            .to_string();
        assert!(
            err.to_lowercase().contains("never terminate") && err.contains("until_current: false"),
            "the refusal must say what would happen (the run does not end — it does \
             not merely finish late, the way the SQL engines would) AND name the \
             setting that accepts continuous streaming instead: {err}"
        );

        let with_cause = until_current_bound(
            true,
            None,
            Some("CommandNotFound (59): no such command: 'hello'".to_string()),
        )
        .expect_err("still a refusal")
        .to_string();
        assert!(
            with_cause.contains("no such command: 'hello'"),
            "the driver's own error must reach the operator — it names the cause in \
             one line where a generic message sends them to check permissions they \
             never had a problem with: {with_cause}"
        );
    }

    #[test]
    fn an_event_of_the_saved_time_was_read_and_a_later_one_was_not() {
        use mongodb::bson::Timestamp;
        let t = |time, increment| Some(Timestamp { time, increment });
        assert!(was_read(t(100, 1), t(100, 1)));
        assert!(!was_read(t(100, 2), t(100, 1)));
        assert!(!was_read(None, t(100, 1)));
        assert!(!was_read(t(100, 1), None));
    }

    /// A token opens with its cluster time; a string of another shape has none.
    #[test]
    fn a_token_tells_its_cluster_time() {
        use mongodb::bson::Timestamp;
        let at = Timestamp {
            time: 100,
            increment: 10,
        };
        assert_eq!(token_time("82000000640000000A"), Some(at));
        assert_eq!(token_time("82000000640000000"), None);
        assert_eq!(token_time("81000000640000000A"), None);
    }

    /// A `hello` answer names a replica set, a mongos or a standalone.
    #[test]
    fn a_hello_answer_names_the_deployment() {
        for (hello, want) in [
            (doc! { "setName": "rs0" }, Deployment::ReplicaSet),
            (doc! { "msg": "isdbgrid" }, Deployment::Sharded),
            (doc! { "msg": "other" }, Deployment::Standalone),
            (doc! { "ismaster": true }, Deployment::Standalone),
        ] {
            assert_eq!(Deployment::of(&hello), want, "{hello}");
        }
    }

    #[test]
    fn past_time_bound_both_directions() {
        use mongodb::bson::Timestamp;
        let t = |time: u32| Some(Timestamp { time, increment: 0 });
        assert!(past_time_bound(true, t(101), t(100)));
        assert!(!past_time_bound(true, t(100), t(100)));
        assert!(!past_time_bound(true, t(99), t(100)));
        assert!(!past_time_bound(false, t(101), t(100)));
        assert!(!past_time_bound(true, t(101), None));
        assert!(!past_time_bound(true, None, t(100)));
    }
}

#[cfg(test)]
mod refusal_text_tests {
    use crate::source::cdc::checkpoint_identity::RECOVER;
    use crate::source::mongo::cdc::dropped_capture_message;
    use mongodb::change_stream::event::OperationType;

    /// A removed capture names what was removed and how, says why skipping is wrong, and ends in the recovery steps.
    #[test]
    fn a_removed_capture_names_what_was_removed_the_harm_and_the_recovery() {
        let said = dropped_capture_message(&OperationType::Drop, "shop", Some("orders"));
        assert!(
            said.starts_with(
                "mongodb cdc: captured collection `shop.orders` was removed by `Drop`"
            ),
            "{said}"
        );
        assert!(
            said.contains("leave every document it held live in the destination"),
            "{said}"
        );
        assert!(said.ends_with(RECOVER), "{said}");
        let whole = dropped_capture_message(&OperationType::DropDatabase, "shop", None);
        assert!(
            whole
                .starts_with("mongodb cdc: captured database `shop` was removed by `DropDatabase`"),
            "{whole}"
        );
        assert!(whole.ends_with(RECOVER), "{whole}");
    }
}

#[cfg(test)]
mod ordinal_tests {
    use crate::source::cdc::Position;
    use crate::source::mongo::cdc::{
        OrdinalClock, cluster_time_u64, decode_resume_token, encode_resume_token, stamp_event,
    };
    use serde_json::json;

    fn run(clock: &mut OrdinalClock, cts: &[u64]) -> Vec<(u64, u64)> {
        cts.iter().map(|ct| clock.stamp(*ct).unwrap()).collect()
    }

    /// Events sharing a clusterTime are numbered from zero; a new clusterTime restarts the count.
    #[test]
    fn the_clock_counts_events_sharing_a_cluster_time_from_zero() {
        let mut c = OrdinalClock::default();
        assert_eq!(
            run(&mut c, &[5, 5, 5, 6, 7, 7]),
            vec![(5, 0), (5, 1), (5, 2), (6, 0), (7, 0), (7, 1)]
        );
    }

    /// A restart from any event's persisted position stamps the rest exactly as the unbroken stream did.
    #[test]
    fn a_clock_restored_from_any_checkpoint_stamps_the_rest_as_the_unbroken_stream_did() {
        let cts = [5u64, 5, 5, 6, 6, 7, 8, 8, 8, 8];
        let whole = run(&mut OrdinalClock::default(), &cts);
        for cut in 1..cts.len() {
            let (ct, ord) = whole[cut - 1];
            let mut resumed = OrdinalClock::from_checkpoint(&json!({ "ct": ct, "ord": ord }));
            assert_eq!(run(&mut resumed, &cts[cut..]), whole[cut..], "cut {cut}");
        }
    }

    /// A checkpoint written before the position carried `ct` and `ord` starts the clock at zero.
    #[test]
    fn a_checkpoint_without_ct_and_ord_starts_the_clock_at_zero() {
        for old in [
            json!({ "_data": "826A" }),
            json!({ "_data": "826A", "rt": "0e" }),
        ] {
            let mut c = OrdinalClock::from_checkpoint(&old);
            assert_eq!(c, OrdinalClock::default());
            assert_eq!(c.stamp(9).unwrap(), (9, 0));
        }
        let mut anchor = OrdinalClock::from_checkpoint(&json!({ "ct": 0, "ord": 0 }));
        assert_eq!(anchor.stamp(1).unwrap(), (1, 0));
    }

    /// A place with no next one at the same clusterTime is refused; a later clusterTime starts over.
    #[test]
    fn an_ordinal_with_no_next_value_is_refused() {
        let held = json!({ "_data": "826A", "ct": 7, "ord": u64::MAX });
        let err = OrdinalClock::from_checkpoint(&held).stamp(7).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
        let mut later = OrdinalClock::from_checkpoint(&held);
        assert_eq!(later.stamp(8).unwrap(), (8, 0));
    }

    /// A clusterTime is its seconds in the high half and its increment in the low half.
    #[test]
    fn an_event_without_a_cluster_time_is_refused_with_the_server_side_cause() {
        let mut clock = OrdinalClock::default();
        let err = stamp_event(&mut clock, None).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_PREREQUISITE")
        );
        assert_eq!(
            err.to_string(),
            "mongodb cdc: the server sent a change event with no clusterTime, which every change event of MongoDB 4.4 and later carries; rivet cannot order that event against the ones around it, so nothing after it was read. Point `source.url` at a MongoDB 4.4 or later replica set or sharded cluster, then re-run"
        );
        let t = |time, increment| mongodb::bson::Timestamp { time, increment };
        assert_eq!(
            stamp_event(&mut clock, Some(t(1, 2))).unwrap(),
            (cluster_time_u64(t(1, 2)), 0)
        );
        assert_eq!(
            stamp_event(&mut clock, Some(t(1, 2))).unwrap(),
            (cluster_time_u64(t(1, 2)), 1)
        );
    }

    #[test]
    fn a_cluster_time_packs_seconds_over_increment() {
        let t = |time, increment| mongodb::bson::Timestamp { time, increment };
        assert_eq!(cluster_time_u64(t(1, 2)), (1 << 32) | 2);
        assert_eq!(cluster_time_u64(t(0, u32::MAX)), u64::from(u32::MAX));
        assert_eq!(cluster_time_u64(t(u32::MAX, u32::MAX)), u64::MAX);
    }

    /// The largest clusterTime survives the checkpoint's JSON as an unsigned integer.
    #[test]
    fn the_largest_cluster_time_survives_the_checkpoint_json() {
        let token = decode_resume_token(&json!({ "_data": "826A" })).unwrap();
        let pos = encode_resume_token(&token, (u64::MAX, u64::MAX - 1)).unwrap();
        let text = pos.json().to_string();
        let back: serde_json::Value = serde_json::from_str(&text).unwrap();
        let c = OrdinalClock::from_checkpoint(&back);
        assert_eq!(
            c,
            OrdinalClock {
                ct: u64::MAX,
                ord: u64::MAX - 1
            }
        );
    }

    /// The persisted shapes: the old pair, the new quadruple, and an anchor at zero; each still decodes to its token.
    #[test]
    fn the_position_shapes_a_checkpoint_may_hold_all_decode_to_the_same_token() {
        let token = decode_resume_token(&json!({ "_data": "826A4E" })).unwrap();
        let stamped = encode_resume_token(&token, (7, 3)).unwrap();
        let anchor = encode_resume_token(&token, (0, 0)).unwrap();
        let mut unstamped = stamped.json().clone();
        unstamped
            .as_object_mut()
            .unwrap()
            .retain(|k, _| k != "ct" && k != "ord");
        let old = Position::new(unstamped);
        let keys = |p: &Position| {
            let mut k: Vec<String> = p.json().as_object().unwrap().keys().cloned().collect();
            k.sort();
            k
        };
        assert_eq!(keys(&old), ["_data", "rt"]);
        assert_eq!(keys(&stamped), ["_data", "ct", "ord", "rt"]);
        assert_eq!(stamped.json()["ct"], 7);
        assert_eq!(stamped.json()["ord"], 3);
        assert_eq!(anchor.json()["ct"], 0);
        assert_eq!(anchor.json()["ord"], 0);
        let want = serde_json::to_value(&token).unwrap();
        for p in [&old, &stamped, &anchor] {
            let got = decode_resume_token(p.json()).unwrap();
            assert_eq!(serde_json::to_value(&got).unwrap(), want);
        }
        let legacy = decode_resume_token(&json!({ "_data": "826A4E" })).unwrap();
        assert_eq!(serde_json::to_value(&legacy).unwrap(), want);
    }
}

#[cfg(test)]
mod error_code_tests {
    use crate::source::mongo::cdc;

    /// A checkpoint of a shape no rivet wrote is the checkpoint refusal (exit 5).
    #[test]
    fn an_unrecognised_resume_token_checkpoint_is_refused_by_code() {
        let err = cdc::decode_resume_token(&serde_json::json!({ "foo": 1 })).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
    }

    /// A token cut or changed in the file is the same refusal and names the token, not the cursor or the server's setup.
    #[test]
    fn a_damaged_resume_token_is_refused_as_the_checkpoint_it_is() {
        for rt in ["00ff", "0", "zz", "\u{e9}"] {
            let err =
                crate::source::mongo::cdc::decode_resume_token(&serde_json::json!({ "rt": rt }))
                    .unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
            let shown = format!(
                "{:#}",
                crate::source::cdc::with_setup_hint(err, cdc::MONGO_CDC_HINT)
            );
            assert!(
                shown.starts_with("mongodb cdc: the resume token"),
                "{shown}"
            );
        }
    }

    /// The first event fixes the bracket; a different one warns once and never again.
    #[test]
    fn a_second_id_bracket_warns_once() {
        let mut first = None;
        assert!(!cdc::hetero_should_warn(&mut first, false, Some(0)));
        assert_eq!(first, Some(Some(0)));
        assert!(!cdc::hetero_should_warn(&mut first, false, Some(0)));
        assert!(cdc::hetero_should_warn(&mut first, false, Some(2)));
        assert!(!cdc::hetero_should_warn(&mut first, true, Some(2)));
        let mut unrecorded = None;
        assert!(!cdc::hetero_should_warn(&mut unrecorded, true, Some(0)));
        assert_eq!(unrecorded, None);
    }

    /// Anchoring against a server that cannot be reached fails and pins nothing.
    #[test]
    fn anchoring_an_unreachable_server_fails_and_writes_no_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("o.ckpt");
        let url = "mongodb://u:p@127.0.0.1:1/app?serverSelectionTimeoutMS=300";
        cdc::pin_checkpoint_at_current(url, None, &ckpt).unwrap_err();
        assert!(!ckpt.exists());
    }
}

#[cfg(test)]
mod vanished_document_tests {
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{ChangeEvent, ChangeOp};
    use crate::source::mongo::DocumentText;
    use crate::source::mongo::cdc::{Deployment, MongoCdcCapability, to_change_event};
    use crate::source::mongo::stored::StoredEvent;

    /// The stream refuses a second `_id` type of a keyed collection, and an `_id` that is not UTF-8.
    #[test]
    fn a_stream_admits_only_the_ids_it_can_deliver() {
        use mongodb::bson::{RawDocumentBuf, doc};
        let mut ids = crate::source::mongo::cdc::IdWatch {
            keyed_tables: vec!["orders".to_string()],
            delivered: Default::default(),
            first: None,
            warned: false,
        };
        let mut admit = |key: Vec<u8>| {
            let mut event = change("insert", None);
            event.document_key = Some(RawDocumentBuf::from_bytes(key).expect("a key"));
            ids.admit(&event)
        };
        let key = |doc| mongodb::bson::to_vec(&doc).expect("its bytes");
        admit(key(doc! { "_id": 7_i32 })).expect("the first type");
        let mixed = admit(key(doc! { "_id": "x" })).expect_err("a second type");
        let code = crate::error::code_of(&mixed).map(|c| c.id);
        assert_eq!(code, Some("RIVET_SOURCE_ID_TYPES_MIXED"));
        let mut broken = key(doc! { "_id": "ZZ" });
        let at = broken
            .windows(2)
            .position(|w| w == b"ZZ")
            .expect("the text");
        broken[at] = 0xc3;
        let refused = admit(broken).expect_err("not UTF-8");
        crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5);
    }

    /// One driver change event of `op` on `shop.orders` with `_id` 7 and the given post-image.
    fn change(op: &str, full_document: Option<mongodb::bson::Document>) -> StoredEvent {
        use mongodb::bson::{Bson, doc};
        let mut raw = doc! {
            "_id": { "_data": "8200000001000000012B" },
            "operationType": op,
            "ns": { "db": "shop", "coll": "orders" },
            "documentKey": { "_id": 7_i32 },
        };
        raw.insert(
            "fullDocument",
            full_document.map_or(Bson::Null, Bson::Document),
        );
        let bytes = mongodb::bson::to_vec(&raw).expect("its bytes");
        mongodb::bson::from_slice(&bytes).expect("a well-formed change event")
    }

    fn document_cell(ev: &ChangeEvent) -> RivetValue {
        let image = ev.before.as_ref().or(ev.after.as_ref()).expect("one image");
        image[1].clone()
    }

    /// An update whose document is gone, a delete without a pre-image and an insert keep the cell they have always had.
    #[test]
    fn the_document_cell_of_an_event_is_the_post_image_or_null() {
        use mongodb::bson::doc;
        let to =
            |cse| to_change_event(cse, DocumentText::default(), "shop", (1, 0), false).unwrap();
        let gone = to(change("update", None));
        assert_eq!(gone.op, ChangeOp::Update);
        assert_eq!(document_cell(&gone), RivetValue::Null);
        let replaced = to(change("replace", None));
        assert_eq!(document_cell(&replaced), RivetValue::Null);
        let delete = to(change("delete", None));
        assert_eq!(delete.op, ChangeOp::Delete);
        assert_eq!(document_cell(&delete), RivetValue::Null);
        for op in ["insert", "update", "replace"] {
            let ev = to(change(op, Some(doc! { "_id": 7_i32, "v": "x" })));
            let RivetValue::Bytes(b) = document_cell(&ev) else {
                panic!("{op} with a post-image carries it");
            };
            assert!(String::from_utf8(b).unwrap().contains("\"v\""), "{op}");
        }
    }

    /// A replacement that writes the `_id` another way, one value to MongoDB, retracts the row of the old text; every other change retracts none.
    #[test]
    fn a_respelled_id_retracts_the_row_it_was_written_under() {
        use mongodb::bson::{Bson, doc};
        let bytes = |cells: &[&str]| -> Vec<RivetValue> {
            let text = |cell: &&str| RivetValue::Bytes(cell.as_bytes().to_vec());
            cells.iter().map(text).collect()
        };
        for (typed, key, left) in [
            (false, &["7.0"][..], &["7"][..]),
            (true, &["7.0", "number"][..], &["7", "number"][..]),
        ] {
            let to = |op: &str, document| {
                let cse = change(op, document);
                to_change_event(cse, DocumentText::default(), "shop", (1, 0), typed).unwrap()
            };
            for op in ["replace", "update"] {
                let ev = to(op, Some(doc! { "_id": 7.0, "v": "x" }));
                let mut before = bytes(left);
                before.push(RivetValue::Null);
                assert_eq!(ev.before, Some(before), "{op}");
                let after = ev.after.unwrap();
                assert!(after.starts_with(&bytes(key)), "{op}: {after:?}");
            }
            for id in [Bson::Int32(7), Bson::Int64(7)] {
                let ev = to("replace", Some(doc! { "_id": id, "v": "x" }));
                assert_eq!(ev.before, None);
            }
            assert_eq!(to("update", None).before, None);
            assert_eq!(to("update", Some(doc! { "v": "x" })).before, None);
        }
    }

    /// An event of a typed collection names the type of its `_id` between the `_id` and the document.
    #[test]
    fn an_event_of_a_typed_collection_carries_the_type_of_its_id() {
        for (typed, names, cells) in [
            (false, &["_id", "document"][..], &["7"][..]),
            (
                true,
                &["_id", "_id_type", "document"][..],
                &["7", "number"][..],
            ),
        ] {
            let cse = change("delete", None);
            let ev = to_change_event(cse, DocumentText::default(), "shop", (1, 0), typed).unwrap();
            assert_eq!(ev.image_names.as_deref().unwrap(), names);
            let mut want: Vec<RivetValue> = (cells.iter())
                .map(|cell| RivetValue::Bytes(cell.as_bytes().to_vec()))
                .collect();
            want.push(RivetValue::Null);
            assert_eq!(ev.before, Some(want));
        }
    }

    /// The tier text says what the code does with an update whose document is gone, and no longer says it refuses.
    #[test]
    fn the_tier_text_names_the_null_update_row_it_writes() {
        for major in [4, 5, 6, 8] {
            let tier = MongoCdcCapability {
                server_version: format!("{major}.0.0"),
                major,
                deployment: Deployment::ReplicaSet,
            }
            .tier();
            assert!(
                !tier.contains("refuses"),
                "{major}.x: the update row is written, not refused: {tier}"
            );
            assert!(
                tier.contains("NULL `document`")
                    && tier.contains("a delete in the same run supersedes it")
                    && tier.contains("RIVET_SOURCE_CDC_TRUNCATED"),
                "{major}.x: {tier}"
            );
            if major < 6 {
                assert!(
                    !tier.contains("post-image")
                        && tier.contains("upgrade to 6.0+ for DELETE pre-images"),
                    "{major}.x: below 6.0 no post-image is promised: {tier}"
                );
            } else {
                assert!(tier.contains("DELETE pre-images"), "{major}.x: {tier}");
            }
        }
    }
}

#[cfg(test)]
mod absent_and_tier_log_tests {
    use crate::source::mongo::cdc::{
        BOUND_WAIT_CEILING, Deployment, MongoCdcCapability, OpenBound, absent_collections,
    };
    use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};

    fn names(of: &[&str]) -> Vec<String> {
        of.iter().map(ToString::to_string).collect()
    }

    /// Only a configured name the database does not hold is absent; a dotted name is read whole.
    #[test]
    fn a_configured_collection_the_database_lacks_is_absent() {
        let present = names(&["orders", "shop.users"]);
        for (configured, absent) in [
            (&["orders", "typo"][..], &["typo"][..]),
            (&["orders", "shop.users"], &[]),
            (&["users"], &["users"]),
        ] {
            assert_eq!(
                absent_collections(&names(configured), &present, "shop"),
                absent
            );
        }
        assert_eq!(
            absent_collections(&names(&["orders"]), &[], "shop"),
            ["orders"]
        );
    }

    #[test]
    fn a_server_below_six_is_warned_for_its_capture_tier_and_one_from_six_is_not() {
        install_warn_capture();
        for (major, warned) in [(5, true), (6, false), (7, false)] {
            let cap = MongoCdcCapability {
                server_version: format!("{major}.9.9"),
                major,
                deployment: Deployment::ReplicaSet,
            };
            cap.log_tier();
            assert_eq!(
                !captured_warnings_mentioning(&format!("server {major}.9.9 ")).is_empty(),
                warned,
                "{major}"
            );
        }
    }

    /// A drain short of its bound waits without a word and warns only when it gives up; one at its bound stops without a word.
    #[test]
    fn a_drain_warns_of_its_bound_only_when_it_gives_up_on_it() {
        install_warn_capture();
        let warned = || captured_warnings_mentioning("did not reach the cluster time").len();
        let read_to = Some("82000000640000000A");
        let opened_at = |time| OpenBound {
            target: Some("81".into()),
            at: None,
            floor: Some(mongodb::bson::Timestamp { time, increment: 0 }),
        };
        let mut waiting = None;
        assert!(opened_at(100).ends_at(read_to, &mut waiting));
        assert_eq!((waiting, warned()), (None, 0));
        assert!(!opened_at(101).ends_at(read_to, &mut waiting));
        assert_eq!((waiting.is_some(), warned()), (true, 0));
        waiting = std::time::Instant::now().checked_sub(BOUND_WAIT_CEILING);
        assert!(waiting.is_some(), "the clock is younger than the ceiling");
        assert!(opened_at(101).ends_at(read_to, &mut waiting));
        assert_eq!(warned(), 1);
    }
}

#[cfg(test)]
mod engine_interface_tests {
    use crate::source::cdc::*;
    use crate::source::engine_interface::EngineInterface as _;
    use crate::source::mongo::MongoEngine;
    use crate::source::mongo::cdc::MONGO_CDC_HINT;
    use crate::source::mongo::fake_server::FakeMongo;

    /// The setup hint names its docs section and serves the refusal of an unreadable log.
    #[test]
    fn the_setup_hint_names_a_docs_section_that_exists() {
        assert_setup_hint(MONGO_CDC_HINT);
    }

    /// A capture of a standalone server is refused by code before anything is written, with the grants policy and without it.
    #[test]
    fn a_standalone_server_is_refused_as_an_unmet_prerequisite() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        for grants in [false, true] {
            let said = MongoEngine
                .refuse_unmet_cdc_prerequisites(
                    crate::source::engine_interface::SourceLink::alone(&fake.url("app"), None),
                    &["t".to_string()],
                    DrainMode::BoundedAtOpen,
                    None,
                    grants,
                )
                .unwrap_err();
            crate::error::assert_coded(&said, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        }
    }

    /// A MongoDB capture refuses at an unreachable server before the anchor.
    #[test]
    fn a_mongo_capture_is_refused_at_an_unreachable_server() {
        let url = "mongodb://u:p@127.0.0.1:1/app?serverSelectionTimeoutMS=300";
        let tables = vec!["orders".to_string()];
        let said = MongoEngine
            .refuse_unmet_cdc_prerequisites(
                crate::source::engine_interface::SourceLink::alone(url, None),
                &tables,
                DrainMode::BoundedAtOpen,
                None,
                true,
            )
            .unwrap_err();
        assert!(
            format!("{said:#}")
                .to_lowercase()
                .contains("server selection"),
            "{said:#}"
        );
    }
}

#[cfg(test)]
mod stream_answer_tests {
    use crate::source::cdc::{ChangeStream, DrainMode, RowImage};
    use crate::source::mongo::DocumentText;
    use crate::source::mongo::cdc::{
        MongoChangeStream, OpenBound, Reading, never_named, read_to, refuse_absent_captures,
    };
    use crate::source::mongo::fake_server::FakeMongo;
    use mongodb::bson::doc;

    /// A server whose lowest `_id` is an integer and whose highest is a text.
    fn mixed_ids() -> FakeMongo {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        fake.shelf.lock().unwrap().on_find = Some(Box::new(|shelf, find| {
            let lowest = find.get_document("sort").and_then(|s| s.get_i32("_id")) == Ok(1);
            shelf.docs = vec![match lowest {
                true => mongodb::bson::doc! { "_id": 1 },
                false => mongodb::bson::doc! { "_id": "1" },
            }];
        }));
        fake
    }

    /// The stream of the keyed collection `t` of `fake`, resuming from `checkpoint`.
    fn keyed_stream(
        fake: &FakeMongo,
        checkpoint: Option<&std::path::Path>,
    ) -> crate::error::Result<MongoChangeStream> {
        stream_of(fake, checkpoint, &["t".to_string()])
    }

    /// The stream of the collection `t` of `fake`, with the `keyed` ones merged by `_id`.
    fn stream_of(
        fake: &FakeMongo,
        checkpoint: Option<&std::path::Path>,
        keyed: &[String],
    ) -> crate::error::Result<MongoChangeStream> {
        MongoChangeStream::open(
            &fake.url("shop"),
            None,
            checkpoint,
            DocumentText::default(),
            DrainMode::Continuous,
            &["t".to_string()],
            keyed,
            None,
        )
    }

    /// A stream whose first run finds two `_id` types records them and delivers the type of each, on that run and the next; one that resumes without such a record, or keeps none, is refused.
    #[test]
    fn a_stream_that_starts_over_mixed_ids_delivers_their_type() {
        let fake = mixed_ids();
        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("o.ckpt");
        for run in ["first", "next"] {
            let stream = keyed_stream(&fake, Some(&ckpt)).expect(run);
            let typed = stream.readable_columns("t").expect(run);
            assert_eq!(typed.columns, ["_id", "_id_type", "document"]);
            assert_eq!(typed.select, "SELECT _id, _id_type, document FROM t");
            assert_eq!(stream.readable_columns("other"), None);
        }
        crate::source::cdc::Position::new(serde_json::json!({"_data": "82"}))
            .save(&ckpt)
            .unwrap();
        for checkpoint in [Some(ckpt.as_path()), None] {
            let err = keyed_stream(&fake, checkpoint).err().expect("a refusal");
            crate::error::assert_coded(&err, "RIVET_SOURCE_ID_TYPES_MIXED", 5);
        }
    }

    /// The ends of the ids are asked once, at the open, which hands on what the catalog would answer of a collection whose rows carry no type; a second question is put to the server.
    #[test]
    fn the_open_hands_on_the_schema_of_what_it_asked() {
        use crate::source::cdc::CdcSchemaResolver;
        let overrides = crate::types::ColumnOverrides::new();
        for (ids, native) in [
            (vec![], "objectid"),
            (vec![1, 2], "number (int, long, double or decimal)"),
        ] {
            let docs = ids.iter().map(|id| doc! { "_id": id }).collect();
            let fake = FakeMongo::serving(&[1; 16], docs);
            let stream = stream_of(&fake, None, &[]).unwrap();
            let asked = fake.shelf.lock().unwrap().finds;
            let facts = stream.opened_keys().facts("t").unwrap().clone();
            assert!(stream.opened_keys().facts("other").is_none());
            let engine = &crate::source::mongo::MongoEngine;
            let mut resolver =
                CdcSchemaResolver::connect_as(engine, &[], &fake.url("shop"), None).unwrap();
            resolver.tell("t", facts);
            let told = resolver.resolve("t", &overrides, None).unwrap();
            assert_eq!(fake.shelf.lock().unwrap().finds, asked, "{native}");
            assert_eq!(told[0].source_native_type, native);
            let (marks, key) = resolver.take_told("t").unwrap();
            assert!(marks.is_empty());
            assert_eq!(key, Some(vec!["_id".to_string()]));
            let again = resolver.resolve("t", &overrides, None).unwrap();
            assert_eq!(fake.shelf.lock().unwrap().finds, asked + 2, "{native}");
            assert_eq!(format!("{again:?}"), format!("{told:?}"));
        }
        let dir = tempfile::tempdir().unwrap();
        let typed = keyed_stream(&mixed_ids(), Some(&dir.path().join("o.ckpt"))).unwrap();
        assert!(typed.opened_keys().facts("t").is_none());
    }

    /// The types an owed collection holds join the checkpoint the run anchored at; without an owed one it stays as it is.
    #[test]
    fn the_types_of_an_owed_baseline_join_the_checkpoint() {
        let fake = mixed_ids();
        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("o.ckpt");
        let held = |ckpt: &std::path::Path| {
            let position = crate::source::cdc::Position::load(ckpt).unwrap();
            position.map(|p| p.json().clone())
        };
        let record = |owed: &[&str]| {
            let owed: Vec<String> = owed.iter().map(ToString::to_string).collect();
            crate::source::mongo::id_types::record_owed(&fake.url("shop"), None, &ckpt, &owed)
        };
        record(&["t"]).unwrap();
        assert_eq!(held(&ckpt), None, "no checkpoint to record in");
        let anchor = serde_json::json!({"_data": "82"});
        crate::source::cdc::Position::new(anchor.clone())
            .save(&ckpt)
            .unwrap();
        record(&[]).unwrap();
        assert_eq!(held(&ckpt), Some(anchor));
        record(&["t"]).unwrap();
        let recorded = serde_json::json!({"_data": "82", "idt": {"t": [0, 2]}});
        assert_eq!(held(&ckpt), Some(recorded));
    }

    /// A Mongo stream reads whole rows, answers no retention warning, resolved identity or readable columns, and hands out a frontier only once it drained.
    #[test]
    fn a_mongo_stream_answers_whole_rows_and_no_retention_identity_or_frontier() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        let mut stream = MongoChangeStream::open(
            &fake.url("shop"),
            None,
            None,
            DocumentText::default(),
            DrainMode::Continuous,
            &[],
            &[],
            None,
        )
        .expect("a stream opens on the fake server");
        assert_eq!(
            stream.row_image(&["t".to_string()]).unwrap(),
            RowImage::Whole
        );
        assert_eq!(stream.retention_warnings(), Vec::<String>::new());
        assert_eq!(stream.resolved_identity("t"), None);
        assert_eq!(stream.readable_columns("t"), None);
        assert_eq!(stream.drained_frontier(), None);
        let end = crate::source::cdc::Position::new(serde_json::json!({"_data": "82"}));
        stream.reading = Reading::Over(Some(end.clone()));
        assert_eq!(stream.drained_frontier(), Some(end));
    }

    /// A bounded drain that met a change made after its open leaves the checkpoint before that change, though the log goes quiet behind it.
    #[test]
    fn a_change_past_the_open_is_left_before_the_checkpoint() {
        use crate::source::cdc::{Drain, Read};
        use mongodb::bson::{Timestamp, doc};
        let at = |time: u32| Timestamp { time, increment: 0 };
        let insert = |id: i32, time: u32, token: &str| {
            doc! {
                "_id": { "_data": token }, "operationType": "insert", "clusterTime": at(time),
                "ns": { "db": "shop", "coll": "t" }, "documentKey": { "_id": id },
                "fullDocument": { "_id": id },
            }
        };
        let [before, past, quiet] = ["820000005A", "820000006E", "8200000078"];
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        {
            let mut shelf = fake.shelf.lock().unwrap();
            shelf.stream_cursor = 7;
            shelf.operation_time = Some(at(100));
            shelf.stream_batches = [
                (vec![insert(1, 90, before)], before),
                (vec![insert(2, 110, past)], past),
                (Vec::new(), quiet),
                (Vec::new(), quiet),
            ]
            .into();
        }
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = dir.path().join("ck");
        let mut stream = MongoChangeStream::open(
            &fake.url("shop"),
            None,
            None,
            DocumentText::default(),
            DrainMode::BoundedAtOpen,
            &[],
            &[],
            None,
        )
        .expect("a stream opens on the fake server");
        let mut drain = Drain::new(&mut stream, &[], Some(&checkpoint), None);
        let mut handed = Vec::new();
        loop {
            match drain.read().unwrap() {
                Read::Change(ev) => {
                    handed.push(ev.position.json()["_data"].clone());
                    drain.commit(ev.position);
                    drain.save_last().unwrap();
                    drain.ack().unwrap();
                }
                Read::PassOver => {}
                Read::End => break,
            }
        }
        drain.close().unwrap();
        assert_eq!(handed, [before], "the change past the open is left");
        let saved = crate::source::cdc::Position::load(&checkpoint).unwrap();
        assert_eq!(saved.unwrap().json()["_data"], before);
    }

    /// The look for a removed collection starts from the saved token, so a damaged one is refused.
    #[test]
    fn a_look_from_a_damaged_checkpoint_is_refused() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        let look = |token: serde_json::Value| {
            let from = crate::source::cdc::Position::new(token);
            crate::source::mongo::cdc::refuse_a_removed_capture(&fake.url("shop"), None, &from, &[])
        };
        look(serde_json::json!({"_data": "82"})).expect("nothing was removed");
        look(serde_json::json!({"_data": 7})).expect_err("no token to look from");
    }

    #[test]
    fn a_dropped_change_stream_closes_its_cursor() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        fake.shelf.lock().unwrap().stream_cursor = 7;
        for _ in 0..20 {
            let mode = DrainMode::Continuous;
            MongoChangeStream::open(
                &fake.url("shop"),
                None,
                None,
                DocumentText::default(),
                mode,
                &[],
                &[],
                None,
            )
            .map(drop)
            .expect("a stream opens on the fake server");
        }
        let killed = fake.shelf.lock().unwrap().cursors_killed;
        assert_eq!(
            killed, 40,
            "the stream that is read and the one that named its start"
        );
    }

    /// A first run saves the position it starts from though the server's first batch holds an event; a server that names none is refused.
    #[test]
    fn a_first_run_has_a_position_on_a_busy_server() {
        for (busy, tokenless) in [(false, false), (true, false), (true, true)] {
            let fake = FakeMongo::serving(&[1; 16], Vec::new());
            {
                let mut shelf = fake.shelf.lock().unwrap();
                shelf.stream_cursor = 7;
                (shelf.busy, shelf.tokenless) = (busy, tokenless);
            }
            let dir = tempfile::tempdir().unwrap();
            let ckpt = dir.path().join("cdc.ckpt");
            let opened = MongoChangeStream::open(
                &fake.url("shop"),
                None,
                Some(&ckpt),
                DocumentText::default(),
                DrainMode::Continuous,
                &[],
                &[],
                None,
            );
            let saved = crate::source::cdc::Position::load(&ckpt)
                .unwrap()
                .map(|p| p.0["_data"].clone());
            if tokenless {
                let refused = opened.map(drop).unwrap_err();
                let code = crate::error::registered_code(&refused);
                assert_eq!(code, Some(crate::error::codes::SOURCE_CDC_PREREQUISITE));
                assert_eq!(saved, None);
            } else {
                opened.map(drop).expect("a stream opens");
                assert_eq!(saved, Some(serde_json::json!("00")), "busy: {busy}");
            }
        }
    }

    /// How far a stream was read is the token of its last batch, an empty one included.
    #[test]
    fn an_empty_batch_says_how_far_the_stream_was_read() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        fake.shelf.lock().unwrap().stream_cursor = 7;
        let mode = DrainMode::Continuous;
        let opened = MongoChangeStream::open(
            &fake.url("shop"),
            None,
            None,
            DocumentText::default(),
            mode,
            &[],
            &[],
            None,
        )
        .expect("a stream opens on the fake server");
        assert_eq!(read_to(&opened.stream.driver).as_deref(), Some("00"));
    }

    /// A stream over a collection the server does not list is refused by the open and before it, and so is one over a view; a login that may not list is served.
    #[test]
    fn a_stream_over_a_collection_the_server_does_not_list_is_refused() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        let tables = ["t".to_string()];
        let asked = || {
            let url = fake.url("shop");
            let opened = MongoChangeStream::open(
                &url,
                None,
                None,
                DocumentText::default(),
                DrainMode::Continuous,
                &tables,
                &[],
                None,
            );
            let before = refuse_absent_captures(&url, None, &tables, None);
            [opened.map(drop), before]
        };
        assert!(asked().iter().all(Result::is_ok));
        fake.shelf.lock().unwrap().view = true;
        for refused in asked() {
            let said = refused.unwrap_err();
            crate::error::assert_coded(&said, "RIVET_SOURCE_CDC_TABLE_UNRESOLVED", 1);
            assert!(
                said.to_string().contains("Set `table:` to `base`"),
                "{said}"
            );
        }
        fake.shelf.lock().unwrap().view = false;
        fake.shelf.lock().unwrap().uuid = None;
        for refused in asked() {
            let said = refused.unwrap_err();
            crate::error::assert_coded(&said, "RIVET_SOURCE_COLLECTION_NOT_FOUND", 1);
        }
        fake.shelf.lock().unwrap().listing_fails = true;
        for refused in asked() {
            crate::error::assert_coded(&refused.unwrap_err(), "RIVET_SOURCE_QUERY_FAILED", 2);
        }
        fake.shelf.lock().unwrap().listing_denied = true;
        assert!(asked().iter().all(Result::is_ok));
    }

    /// Each kind of listed object no event names says what to do instead; an own collection is followed.
    #[test]
    fn what_no_event_names_says_what_to_do_instead() {
        let row = |name: &str, kind: &str| doc! { "name": name, "type": kind };
        let said = |row| never_named(&row).map(|(_, instead)| instead);
        assert_eq!(said(row("t", "collection")), None);
        assert_eq!(said(doc! { "name": "t" }), None);
        for server in ["system.views", "system.buckets.m"] {
            assert!(said(row(server, "collection")).is_some(), "{server}");
        }
        assert!(said(row("m", "timeseries")).unwrap().contains("mode: full"));
    }

    /// A stream that reads on pauses before each event but the first, ends where it is told to, and ends with its cursor.
    #[test]
    fn a_stream_that_reads_on_pauses_and_stops_at_its_token() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        let open = |mode| {
            MongoChangeStream::open(
                &fake.url("shop"),
                None,
                None,
                DocumentText::default(),
                mode,
                &[],
                &[],
                None,
            )
            .expect("a stream opens on the fake server")
        };
        let mut stream = open(DrainMode::Continuous);
        assert!(!stream.waiting().expect("it stays up").caught_up());
        let on = |caught_up, woke| Reading::On { caught_up, woke };
        stream.reading = on(true, true);
        assert!(stream.next_change().is_none());
        assert_eq!(stream.reading, on(true, false), "a pause reads nothing");
        let wait = stream.waiting().unwrap();
        assert!(wait.caught_up());
        wait.stop().unwrap();
        assert!(stream.next_change().is_none() && stream.waiting().is_none());
        let at = stream.drained_frontier().unwrap();
        assert_eq!(at.json()["_data"], "00");
        for (caught_up, woke, alive, then) in [
            ([true, false], false, true, on(true, false)),
            ([false, true], false, true, on(true, false)),
            ([false, false], true, false, on(false, true)),
            ([true, true], false, false, Reading::Over(None)),
        ] {
            assert_eq!(Reading::after(caught_up, woke, alive), then);
        }
        let mut closed = open(DrainMode::Continuous);
        assert!(closed.next_change().is_none());
        assert!(closed.waiting().is_none(), "the server closed the cursor");
        assert!(closed.drained_frontier().is_none());
    }

    /// The oplog is read to its end at open by an event of that time or later, or by an empty batch whose token is past it.
    #[test]
    fn the_end_at_open_is_passed_by_a_later_event_or_an_empty_batch() {
        use mongodb::bson::Timestamp;
        let t = |time: u32| Some(Timestamp { time, increment: 0 });
        let token = |time: u32| format!("82{time:08X}00000000");
        let mut end = OpenBound {
            target: Some(token(90)),
            at: None,
            floor: t(100),
        };
        for (time, past) in [(95, false), (100, true), (101, true)] {
            assert_eq!(end.passed_by(t(time)), past, "an event at {time}");
            assert_eq!(end.reached(Some(&token(time))), past, "a token at {time}");
        }
        assert!(!end.passed_by(None) && !end.reached(None));
        end.floor = None;
        assert!(!end.passed_by(t(101)), "no end is known");
    }
}

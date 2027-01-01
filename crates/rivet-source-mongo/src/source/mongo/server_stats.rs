//! The MongoDB answers to what an operator asks a running server.

use crate::error::Result;
use crate::source::engine_interface::SourceLink;
use crate::source::mongo::errors::Mongo as _;
use crate::source::mongo::{MongoSession, not_allowed};
use crate::source::server_stats::{AnswerLimit, ServerQuestion, ServerStats, StatAnswer};
use futures_util::TryStreamExt as _;
use mongodb::bson::{Bson, Document, doc};

/// What shows a login the operations of others and the state of the server.
const MONITOR: &str = "the role clusterMonitor";

/// The most collections one answer measures.
const MEASURED_COLLECTIONS: usize = 200;

/// Whether the server refused for want of a right.
fn refused(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|link| link.downcast_ref::<mongodb::error::Error>())
        .any(not_allowed)
}

/// The value at the dotted `path` of `doc`.
fn at<'a>(doc: &'a Document, path: &str) -> Option<&'a Bson> {
    let mut parts = path.split('.');
    let mut value = doc.get(parts.next()?)?;
    for part in parts {
        value = value.as_document()?.get(part)?;
    }
    Some(value)
}

/// The number at `path`; the server sends one value as any of its numeric types.
fn number(doc: &Document, path: &str) -> Option<i64> {
    let value = at(doc, path)?;
    let whole = value.as_i64().or_else(|| value.as_i32().map(i64::from));
    whole.or_else(|| format!("{:.0}", value.as_f64()?).parse().ok())
}

/// The text at `path`.
fn text(doc: &Document, path: &str) -> Option<String> {
    Some(at(doc, path)?.as_str()?.to_string())
}

/// `value` with `?` for every scalar, so that only the names of its fields are left.
fn shape(value: &Bson) -> String {
    #[expect(clippy::wildcard_enum_match_arm)]
    match value {
        Bson::Document(inner) => {
            let fields: Vec<String> = inner
                .iter()
                .map(|(name, value)| format!("{name}: {}", shape(value)))
                .collect();
            format!("{{{}}}", fields.join(", "))
        }
        Bson::Array(items) => {
            let mut shapes: Vec<String> = items.iter().take(20).map(shape).collect();
            shapes.dedup();
            format!("[{}]", shapes.join(", "))
        }
        _ => "?".to_string(),
    }
}

/// The fields every driver adds to a command, which say nothing of what it does.
const DRIVER_FIELDS: &[&str] = &[
    "lsid",
    "$clusterTime",
    "$db",
    "$readPreference",
    "txnNumber",
    "autocommit",
    "startTransaction",
    "cursor",
    "maxTimeMS",
    "readConcern",
    "writeConcern",
    "apiVersion",
    "comment",
];

/// The command of an operation: its name, the collection it names and the shape of its arguments, without a value; the server records one change as its bare filter `q` and change `u`.
fn statement(command: &Document, collection: Option<&str>) -> Option<String> {
    let (first, _) = command.iter().next()?;
    let (name, named) = match (first.as_str(), command.contains_key("u")) {
        ("q", true) => ("update", 0),
        ("q", false) => ("delete", 0),
        (command, _) => (command, 1),
    };
    let arguments: Document = command
        .iter()
        .skip(named)
        .filter(|(field, _)| !DRIVER_FIELDS.contains(&field.as_str()))
        .map(|(field, value)| (field.clone(), value.clone()))
        .collect();
    Some(format!(
        "{name} {} {}",
        collection.unwrap_or("-"),
        shape(&Bson::Document(arguments))
    ))
}

/// The namespace of an operation as (database, collection).
fn namespace(op: &Document) -> (Option<String>, Option<String>) {
    let ns = text(op, "ns").unwrap_or_default();
    match ns.split_once('.') {
        Some((db, rest)) => (Some(db.to_string()), Some(rest.to_string())),
        None => (None, None),
    }
}

/// Whether an operation is a client's own work: not the server's, not this question, not a driver waiting for news of the server.
fn is_work(op: &Document) -> bool {
    let command = op.get_document("command").ok();
    let first = command.and_then(|c| c.keys().next()).map(String::as_str);
    let of_server = op.get_str("client").is_err() && op.get_str("client_s").is_err();
    let waits_for_news = matches!(first, Some("hello" | "isMaster" | "ismaster"));
    let asks_this = command
        .and_then(|c| {
            c.get_array("pipeline")
                .ok()?
                .first()?
                .as_document()?
                .keys()
                .next()
        })
        .is_some_and(|stage| stage == "$currentOp");
    !of_server && !waits_for_news && !asks_this
}

/// Microseconds as whole seconds.
fn seconds(micros: Option<i64>) -> Option<String> {
    micros.map(|n| (n / 1_000_000).to_string())
}

/// What an operation waits for.
fn waits_for(op: &Document) -> Option<String> {
    let lock = op.get_bool("waitingForLock").unwrap_or(false);
    let flow = op.get_bool("waitingForFlowControl").unwrap_or(false);
    match (lock, flow) {
        (true, _) => Some("lock".into()),
        (false, true) => Some("flow control: the secondaries are behind".into()),
        (false, false) => None,
    }
}

/// The strongest lock an operation asks for, by the level it is on.
fn lock(op: &Document) -> Option<String> {
    let locks = op.get_document("locks").ok()?;
    let of = |want: &str| {
        let (level, mode) = locks
            .iter()
            .filter(|(_, m)| m.as_str() == Some(want))
            .last()?;
        Some(format!("{level} {}", mode.as_str()?))
    };
    of("W")
        .or_else(|| of("R"))
        .or_else(|| of("w"))
        .or_else(|| of("r"))
}

/// A session with a MongoDB server that answers what an operator asks.
pub(crate) struct MongoStats(MongoSession);

impl MongoStats {
    /// A session with the server at `source`.
    pub(crate) fn open(source: SourceLink<'_>) -> Result<Self> {
        Ok(Self(MongoSession::connect(source.url, source.tls)?))
    }

    /// What `command` answers in `db`, stopped by the server at `limit`.
    fn run(&self, limit: &AnswerLimit, db: &str, mut command: Document) -> Result<Document> {
        command.insert("maxTimeMS", milliseconds(limit)?);
        self.0
            .block_on(async { self.0.client().database(db).run_command(command).await })
            .mongo()
    }

    /// The documents `pipeline` answers on `collection` of `db`, or on the database itself, stopped by the server at `limit`.
    fn aggregate(
        &self,
        limit: &AnswerLimit,
        (db, collection): (&str, Option<&str>),
        pipeline: Vec<Document>,
    ) -> Result<Vec<Document>> {
        let within = std::time::Duration::from_secs(limit.seconds_left());
        let db = self.0.client().database(db);
        self.0
            .block_on(async {
                let cursor = match collection {
                    Some(name) => {
                        let collection = db.collection::<Document>(name);
                        collection.aggregate(pipeline).max_time(within).await?
                    }
                    None => db.aggregate(pipeline).max_time(within).await?,
                };
                cursor.try_collect().await
            })
            .mongo()
    }

    /// The operations that run and the transactions that are open; of this login alone, with a note, where it may not see the others.
    fn operations(&self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<Vec<Document>> {
        let ask = |all: bool| {
            let stage = doc! {"$currentOp": {"allUsers": all, "idleSessions": true, "idleConnections": false}};
            self.aggregate(limit, ("admin", None), vec![stage])
        };
        let found = match ask(true) {
            Ok(found) => found,
            Err(e) if refused(&e) => {
                answer.notes.push(format!(
                    "only the operations of this login are listed; {MONITOR} shows the others"
                ));
                match ask(false) {
                    Ok(found) => found,
                    Err(e) if refused(&e) => Vec::new(),
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        };
        Ok(found.into_iter().filter(is_work).collect())
    }

    /// The running operations and open transactions, the oldest transaction first.
    fn active(&self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        let mut found = self.operations(limit, answer)?;
        found.retain(|op| op.get_bool("active").unwrap_or(false) || op.contains_key("transaction"));
        let open = |op: &Document| number(op, "transaction.timeOpenMicros");
        let runs = |op: &Document| number(op, "microsecs_running");
        found.sort_by_key(|op| std::cmp::Reverse((open(op), runs(op))));
        for op in &found {
            let active = op.get_bool("active").unwrap_or(false);
            let (db, collection) = namespace(op);
            let command = op.get_document("command").ok();
            answer.rows.push(vec![
                session(op),
                text_of_user(op),
                db,
                client(op),
                Some(
                    if active {
                        "active"
                    } else {
                        "idle in transaction"
                    }
                    .to_string(),
                ),
                seconds(runs(op)),
                seconds(open(op)),
                waits_for(op),
                None,
                command.and_then(|c| statement(c, collection.as_deref())),
            ]);
        }
        Ok(())
    }

    /// The operations that wait for a lock; the server does not say who holds it, so the open transactions are named beside them.
    fn blocked(&self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        let found = self.operations(limit, answer)?;
        for op in found
            .iter()
            .filter(|op| op.get_bool("waitingForLock").unwrap_or(false))
        {
            let (_, collection) = namespace(op);
            let command = op.get_document("command").ok();
            answer.rows.push(vec![
                session(op),
                None,
                seconds(number(op, "microsecs_running")),
                text(op, "ns"),
                lock(op),
                command.and_then(|c| statement(c, collection.as_deref())),
                None,
                None,
                None,
                None,
                None,
            ]);
        }
        if answer.rows.is_empty() {
            return Ok(());
        }
        let holders: Vec<String> = found
            .iter()
            .filter(|op| {
                op.contains_key("transaction") && !op.get_bool("waitingForLock").unwrap_or(false)
            })
            .filter_map(|op| {
                let open = seconds(number(op, "transaction.timeOpenMicros"))?;
                Some(format!("{} ({}, open {open} s)", session(op)?, client(op)?))
            })
            .collect();
        answer.notes.push(match holders.is_empty() {
            true => "MongoDB does not say who holds a lock; no transaction is open, so look for a long operation in active_sessions".into(),
            false => format!("MongoDB does not say who holds a lock; the transactions open now are {}", holders.join(", ")),
        });
        Ok(())
    }

    /// The state of the server as `serverStatus` tells it.
    fn health(&self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        let status = match self.run(limit, "admin", doc! {"serverStatus": 1}) {
            Ok(status) => status,
            Err(e) => return answer.add(Err(e), refused, "the state of the server", MONITOR),
        };
        let shown = |path: &str| number(&status, path).map(|n| n.to_string());
        let sum = |a: &str, b: &str| {
            Some((number(&status, a)?.checked_add(number(&status, b)?)?).to_string())
        };
        let role = match (
            status.get_document("repl"),
            at(&status, "repl.isWritablePrimary"),
        ) {
            (Err(_), _) => "standalone or mongos",
            (Ok(_), Some(Bson::Boolean(true))) => "primary",
            (Ok(_), _) => "secondary",
        };
        answer.measure("version", text(&status, "version"), "");
        answer.measure("uptime_s", shown("uptime"), "");
        answer.measure(
            "role",
            Some(role.into()),
            &text(&status, "repl.setName").unwrap_or_default(),
        );
        answer.measure(
            "connections",
            shown("connections.current"),
            "open now, this one and those of the set's own members included",
        );
        answer.measure(
            "connections_left",
            shown("connections.available"),
            "how many more may open",
        );
        answer.measure(
            "running_operations",
            sum(
                "globalLock.activeClients.readers",
                "globalLock.activeClients.writers",
            ),
            "reading or writing now",
        );
        answer.measure(
            "blocked_operations",
            shown("globalLock.currentQueue.total"),
            "waiting for a lock now",
        );
        answer.measure("open_transactions", shown("transactions.currentOpen"), "");
        answer.measure("cache_dirty_bytes", shown("wiredTiger.cache.tracked dirty bytes in the cache"), "changed pages not written yet; over 20 percent of the cache the clients have to write them");
        answer.measure(
            "cache_bytes",
            shown("wiredTiger.cache.maximum bytes configured"),
            "the size of the cache",
        );
        answer.measure(
            "flow_controlled",
            at(&status, "flowControl.isLagged")
                .and_then(Bson::as_bool)
                .map(|b| b.to_string()),
            "true: writes are slowed down because the secondaries are behind",
        );
        Ok(())
    }

    /// The largest collections of `schema`, a database here, or of the one the URL names.
    fn sizes(
        &self,
        limit: &AnswerLimit,
        schema: Option<&str>,
        answer: &mut StatAnswer,
    ) -> Result<()> {
        let db = schema.unwrap_or(self.0.db());
        let listed = self.run(limit, db, doc! {"listCollections": 1, "filter": {"type": "collection"}, "nameOnly": true, "authorizedCollections": true, "cursor": {"batchSize": 10_000}})?;
        let names: Vec<String> = at(&listed, "cursor.firstBatch")
            .and_then(Bson::as_array)
            .into_iter()
            .flatten()
            .filter_map(|c| text(c.as_document()?, "name"))
            .filter(|name| !name.starts_with("system."))
            .collect();
        let mut sized = Vec::new();
        for name in names.iter().take(MEASURED_COLLECTIONS) {
            let stage = doc! {"$collStats": {"storageStats": {}}};
            let found = match self.aggregate(limit, (db, Some(name)), vec![stage]) {
                Ok(found) => found,
                Err(e) => {
                    let what = format!("the size of {db}.{name}");
                    answer.add(Err(e), refused, &what, &format!("the role read on {db}"))?;
                    continue;
                }
            };
            let sum = |path: &str| found.iter().filter_map(|d| number(d, path)).sum::<i64>();
            let bytes = sum("storageStats.totalSize");
            sized.push((
                bytes,
                vec![
                    Some(format!("{db}.{name}")),
                    Some(sum("storageStats.count").to_string()),
                    Some(bytes.to_string()),
                    None,
                    Some(format!(
                        "documents {} bytes before compression, indexes {} bytes",
                        sum("storageStats.size"),
                        sum("storageStats.totalIndexSize")
                    )),
                ],
            ));
        }
        sized.sort_by_key(|(bytes, _)| std::cmp::Reverse(*bytes));
        answer
            .rows
            .extend(sized.into_iter().map(|(_, row)| row).take(20));
        answer.notes.push(format!(
            "the collections of the database {db}; pass `schema` to ask about another database"
        ));
        if names.len() > MEASURED_COLLECTIONS {
            answer.notes.push(format!(
                "{MEASURED_COLLECTIONS} of its {} collections were measured",
                names.len()
            ));
        }
        Ok(())
    }

    /// The operations that took most time, which the server keeps only while its profiler is on.
    fn top(&self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        let db = self.0.db();
        let level = match self.run(limit, db, doc! {"profile": -1}) {
            Ok(level) => level,
            Err(e) => {
                return answer.add(
                    Err(e),
                    refused,
                    "the profiler",
                    &format!("the role dbAdmin on {db}"),
                );
            }
        };
        let slow = number(&level, "slowms").unwrap_or_default();
        if number(&level, "was") == Some(0) {
            answer.unseen.push(format!(
                "MongoDB keeps finished operations only while its profiler is on, and it is off in the database {db}: \
                 db.setProfilingLevel(1) records those over {slow} ms"
            ));
            return Ok(());
        }
        let stages = vec![
            doc! {"$sort": {"millis": -1}},
            doc! {"$group": {"_id": {"ns": "$ns", "op": "$op", "shape": {"$ifNull": ["$queryHash", "$planCacheShapeHash"]}}, "calls": {"$sum": 1}, "ms": {"$sum": "$millis"},
            "docs": {"$sum": "$docsExamined"}, "one": {"$first": "$command"}, "plan": {"$first": "$planSummary"}}},
            doc! {"$sort": {"ms": -1}},
            doc! {"$limit": 10},
        ];
        let found = match self.aggregate(limit, (db, Some("system.profile")), stages) {
            Ok(found) => found,
            Err(e) => {
                return answer.add(
                    Err(e),
                    refused,
                    "the profiler",
                    &format!("the role dbAdmin on {db}"),
                );
            }
        };
        for group in &found {
            let ns = text(group, "_id.ns").unwrap_or_default();
            let collection = ns.split_once('.').map(|(_, c)| c);
            let command = group.get_document("one").ok();
            answer.rows.push(vec![
                command.and_then(|c| statement(c, collection)),
                number(group, "calls").map(|n| n.to_string()),
                number(group, "ms").map(|n| n.to_string()),
                Some(format!(
                    "{}, documents examined {}, plan {}",
                    text(group, "_id.op").unwrap_or_default(),
                    number(group, "docs").unwrap_or_default(),
                    plan(group)
                )),
            ]);
        }
        answer.notes.push(format!("operations the profiler recorded in the database {db}: it keeps the last ones only, and at level 1 those over {slow} ms"));
        Ok(())
    }

    /// What change capture needs of the oplog, and the span it holds.
    fn oplog(&self, limit: &AnswerLimit, answer: &mut StatAnswer) -> Result<()> {
        let status = match self.run(limit, "admin", doc! {"serverStatus": 1, "oplog": 1}) {
            Ok(status) => status,
            Err(e) => return answer.add(Err(e), refused, "the oplog", MONITOR),
        };
        let set = text(&status, "repl.setName");
        let is_set = set.is_some();
        answer.measure(
            "replica_set",
            set.or(Some("no".into())),
            "change capture needs a replica set",
        );
        if !is_set {
            return Ok(());
        }
        let moment = |path: &str| {
            at(&status, path)
                .and_then(Bson::as_timestamp)
                .map(|t| t.time)
        };
        let (from, to) = (moment("oplog.earliestOptime"), moment("oplog.latestOptime"));
        let shown = |at: Option<u32>| {
            let millis = i64::from(at?) * 1000;
            mongodb::bson::DateTime::from_millis(millis)
                .try_to_rfc3339_string()
                .ok()
        };
        answer.measure(
            "oplog_from",
            shown(from),
            "UTC; a reader that stopped before it has lost its place",
        );
        answer.measure("oplog_to", shown(to), "UTC; the last change");
        let span = from.zip(to).and_then(|(from, to)| to.checked_sub(from));
        answer.measure(
            "oplog_span_s",
            span.map(|s| s.to_string()),
            "how long a reader may be stopped",
        );
        let size = self.aggregate(
            limit,
            ("local", Some("oplog.rs")),
            vec![doc! {"$collStats": {"storageStats": {}}}],
        );
        match size {
            Ok(found) => {
                let of = |path: &str| {
                    found
                        .first()
                        .and_then(|d| number(d, path))
                        .map(|n| n.to_string())
                };
                answer.measure("oplog_bytes", of("storageStats.size"), "in the oplog now");
                answer.measure(
                    "oplog_limit_bytes",
                    of("storageStats.maxSize"),
                    "the oldest changes leave at this size",
                );
                Ok(())
            }
            Err(e) => answer.add(Err(e), refused, "the size of the oplog", MONITOR),
        }
    }
}

/// The plan of a profiled operation by its kind and index names, without the bounds.
fn plan(group: &Document) -> String {
    text(group, "plan").unwrap_or_else(|| "-".into())
}

/// The time left as the server takes it.
fn milliseconds(limit: &AnswerLimit) -> Result<i64> {
    i64::try_from(limit.seconds_left() * 1000).map_err(|e| {
        crate::error::coded(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            e.to_string(),
        )
    })
}

/// The connection an operation runs on, the name other tools show it under.
fn session(op: &Document) -> Option<String> {
    number(op, "connectionId").map(|id| format!("conn{id}"))
}

/// Who runs an operation.
fn text_of_user(op: &Document) -> Option<String> {
    let users = op.get_array("effectiveUsers").ok()?;
    text(users.first()?.as_document()?, "user")
}

/// Where an operation comes from.
fn client(op: &Document) -> Option<String> {
    let from = text(op, "client").or_else(|| text(op, "client_s"))?;
    Some(match text(op, "appName") {
        Some(app) => format!("{from} {app}"),
        None => from,
    })
}

impl ServerStats for MongoStats {
    fn answer(
        &mut self,
        question: ServerQuestion,
        schema: Option<&str>,
        limit: &AnswerLimit,
    ) -> Result<StatAnswer> {
        let mut answer = StatAnswer::default();
        match question {
            ServerQuestion::Health => self.health(limit, &mut answer)?,
            ServerQuestion::ActiveSessions => self.active(limit, &mut answer)?,
            ServerQuestion::BlockedSessions => self.blocked(limit, &mut answer)?,
            ServerQuestion::TableSizes => self.sizes(limit, schema, &mut answer)?,
            ServerQuestion::TopQueries => self.top(limit, &mut answer)?,
            ServerQuestion::ChangeLog => self.oplog(limit, &mut answer)?,
        }
        Ok(answer)
    }

    fn without_values(&self, statement: &str) -> String {
        statement.to_string()
    }
}

#[cfg(test)]
mod tests {
    use crate::source::mongo::server_stats::statement;
    use mongodb::bson::doc;

    /// A statement names its command, collection, fields and operators, and no value.
    #[test]
    fn a_command_is_shown_without_its_values() {
        for (command, shown) in [
            (
                doc! {"find": "t", "filter": {"card": "4111", "n": {"$gt": 5}}, "lsid": {"id": 1}, "$db": "d"},
                "find t {filter: {card: ?, n: {$gt: ?}}}",
            ),
            (
                doc! {"q": {"_id": 9}, "u": {"$set": {"card": "4111"}}, "multi": false},
                "update t {q: {_id: ?}, u: {$set: {card: ?}}, multi: ?}",
            ),
            (
                doc! {"q": {"_id": 9}, "limit": 1},
                "delete t {q: {_id: ?}, limit: ?}",
            ),
        ] {
            assert_eq!(statement(&command, Some("t")).as_deref(), Some(shown));
        }
        assert_eq!(statement(&doc! {}, None), None);
    }
}

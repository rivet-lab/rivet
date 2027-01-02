//! A server of each engine in the state an operator asks about: one session holds a row, another waits for it.

use crate::common::{
    LiveSource, MongoTest, MssqlSession, POSTGRES_URL, PgRole, SqlEngine, add_rows_sql, create_sql,
    drop_table_sql, unique_name,
};
#[cfg(feature = "oracle")]
use crate::common::{OracleLogonUser, ora_conn_to, ora_system_exec};
use ::mysql::prelude::Queryable;
use rivet::config::SourceType;
use rivet_core::facade::url_text::host_port_span;
use std::thread::JoinHandle;

/// The value both sessions of a scene write, which no answer may show.
pub const SCENE_SECRET: &str = "hunter2";

/// What the code put under a server's names answers.
pub const PLANTED: &str = "planted";

/// An open connection of the engine's own client, the second source of every answer.
enum Session {
    Pg(::postgres::Client),
    Mysql(::mysql::Conn),
    Mssql(MssqlSession),
    #[cfg(feature = "oracle")]
    Oracle(oracledb::Connection),
}

/// The port `url` names.
fn port(url: &str) -> u16 {
    let at = host_port_span(url);
    let port = at.rsplit(':').next().and_then(|p| p.parse().ok());
    port.unwrap_or_else(|| panic!("no port in {at}"))
}

impl Session {
    /// A connection of `engine` to `url`.
    fn open(engine: SqlEngine, url: &str) -> Self {
        match engine {
            SqlEngine::Pg => {
                Session::Pg(::postgres::Client::connect(url, ::postgres::NoTls).expect("pg"))
            }
            SqlEngine::Mysql => Session::Mysql(::mysql::Conn::new(url).expect("mysql")),
            SqlEngine::Mssql => Session::Mssql(MssqlSession::open(port(url))),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => Session::Oracle(ora_conn_to(url)),
        }
    }

    /// Run `sql`; the first cell of a query, which must be text.
    fn ask(&mut self, sql: &str) -> Option<String> {
        let failed = |e: &dyn std::fmt::Display| -> ! { panic!("{sql}: {e}") };
        match self {
            Session::Pg(c) => {
                let found = c.simple_query(sql).unwrap_or_else(|e| failed(&e));
                found.iter().find_map(|m| {
                    let ::postgres::SimpleQueryMessage::Row(row) = m else {
                        return None;
                    };
                    row.get(0).map(str::to_string)
                })
            }
            Session::Mysql(c) => {
                let row: Option<::mysql::Row> = c.query_first(sql).unwrap_or_else(|e| failed(&e));
                row?.get(0)
            }
            Session::Mssql(c) => c.ask(sql),
            #[cfg(feature = "oracle")]
            Session::Oracle(c) if sql.starts_with("SELECT") => {
                let mut rows = c.query(sql, &[]).unwrap_or_else(|e| failed(&e));
                let row = rows.next()?.unwrap_or_else(|e| failed(&e));
                row.get(0).unwrap_or_else(|e| failed(&e))
            }
            #[cfg(feature = "oracle")]
            Session::Oracle(c) => {
                c.execute(sql, &[]).unwrap_or_else(|e| failed(&e));
                None
            }
        }
    }
}

/// What the engine's own client is asked: how its server spells it.
struct Spelled {
    /// The id the server gives the asking session.
    id: &'static str,
    begin: Option<&'static str>,
    /// A measure of `server_health` and the query that answers the same.
    health: (&'static str, &'static str),
    /// A measure of `change_log` and the query that answers the same.
    change_log: (&'static str, &'static str),
    /// Loses the server's counters of the table that follows, as a crash does and as a standby never has them.
    lose_counters: Option<&'static str>,
}

/// The spelling of `engine`.
fn spelled(engine: SqlEngine) -> Spelled {
    match engine {
        SqlEngine::Pg => Spelled {
            id: "SELECT pg_backend_pid()::text",
            begin: Some("BEGIN"),
            health: ("connection_limit", "SHOW max_connections"),
            change_log: ("wal_level", "SHOW wal_level"),
            lose_counters: Some(
                "SELECT pg_stat_reset_single_table_counters(oid) FROM pg_class WHERE relname = ",
            ),
        },
        SqlEngine::Mysql => Spelled {
            id: "SELECT CAST(CONNECTION_ID() AS CHAR)",
            begin: Some("BEGIN"),
            health: ("connection_limit", "SELECT CAST(@@max_connections AS CHAR)"),
            change_log: ("binlog_format", "SELECT @@binlog_format"),
            lose_counters: None,
        },
        SqlEngine::Mssql => Spelled {
            id: "SELECT CAST(@@SPID AS varchar(20))",
            begin: Some("BEGIN TRAN"),
            health: (
                "connection_limit",
                "SELECT CAST(@@MAX_CONNECTIONS AS varchar(20))",
            ),
            change_log: (
                "recovery_model",
                "SELECT CAST(DATABASEPROPERTYEX(DB_NAME(), 'Recovery') AS varchar(20))",
            ),
            lose_counters: None,
        },
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => Spelled {
            id: "SELECT SYS_CONTEXT('USERENV', 'SID') FROM dual",
            begin: None,
            health: (
                "connection_limit",
                "SELECT value FROM v$parameter WHERE name = 'sessions'",
            ),
            change_log: ("log_mode", "SELECT log_mode FROM v$database"),
            lose_counters: None,
        },
    }
}

/// `url` of `engine` with a login that sees the sessions of others: the stand's plain MySQL login does not.
fn seeing_all(engine: SqlEngine, url: &str) -> String {
    match engine {
        SqlEngine::Mysql => url.replace("//rivet:", "//root:"),
        SqlEngine::Pg | SqlEngine::Mssql => url.to_string(),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => url.to_string(),
    }
}

/// What ends the wait of a scene and takes its table away.
type Release = Box<dyn FnOnce()>;

/// A server where one session holds a row of a three-row table and another waits for it.
pub struct ServerScene {
    /// The source URL of the scene's database.
    pub url: String,
    /// The table as an answer names it, and the schema it is in.
    pub table: String,
    pub schema: String,
    /// What the `session` or the `client` of each session's row ends with.
    pub blocker: String,
    pub waiter: String,
    /// The measures a second client read: of `server_health` and of `change_log`.
    pub health: (String, String),
    pub change_log: (String, String),
    /// Whether the server says who holds a lock.
    pub names_the_holder: bool,
    release: Option<Release>,
}

impl ServerScene {
    /// The scene on the server of `kind` at `url`, asked as a login that sees every session.
    pub fn on(kind: SourceType, url: &str) -> Self {
        match LiveSource::of(kind) {
            LiveSource::Sql(engine) => of_tables(engine, url),
            LiveSource::Mongo => of_collections(url),
        }
    }
}

impl Drop for ServerScene {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

/// The scene of a SQL engine: two sessions update one row.
fn of_tables(engine: SqlEngine, url: &str) -> ServerScene {
    let url = seeing_all(engine, url);
    let spelled = spelled(engine);
    let mut own = Session::open(engine, &url);
    let table = unique_name("mcp_scene").to_lowercase();
    own.ask(&create_sql(&table, "(id INT PRIMARY KEY, v VARCHAR(60))"));
    for id in 1..=3 {
        own.ask(&add_rows_sql(&table, &format!("VALUES ({id}, 'a')")));
    }
    if engine.folds_upper() {
        own.ask("COMMIT");
    }
    let shown = match engine.folds_upper() {
        true => table.to_uppercase(),
        false => table.clone(),
    };
    if let Some(sql) = engine.row_estimate_sql(&shown) {
        own.ask(&sql);
    }
    if let Some(lose) = spelled.lose_counters {
        own.ask(&format!("{lose}'{shown}'"));
    }
    let health = own.ask(spelled.health.1).expect("a limit");
    let change_log = own.ask(spelled.change_log.1).expect("a setting");
    let hold = format!("UPDATE {table} SET v = '{SCENE_SECRET}' WHERE id = 1");
    let mut blocker = Session::open(engine, &url);
    let held = blocker.ask(spelled.id).expect("an id");
    if let Some(begin) = spelled.begin {
        blocker.ask(begin);
    }
    blocker.ask(&hold);
    let mut waiter = Session::open(engine, &url);
    let waits = waiter.ask(spelled.id).expect("an id");
    let waiting: JoinHandle<()> = std::thread::spawn(move || {
        waiter.ask(&hold);
    });
    let schema = engine.own_schema().to_string();
    let named = |(measure, _): (&str, &str), value| (measure.to_string(), value);
    ServerScene {
        url,
        table: format!("{schema}.{shown}"),
        schema,
        blocker: held,
        waiter: waits,
        health: named(spelled.health, health),
        change_log: named(spelled.change_log, change_log),
        names_the_holder: true,
        release: Some(Box::new(move || {
            blocker.ask("ROLLBACK");
            waiting.join().expect("the waiter");
            own.ask(&drop_table_sql(&table));
        })),
    }
}

/// The scene of MongoDB: a transaction holds a document and a drop of its collection waits.
fn of_collections(url: &str) -> ServerScene {
    let db = unique_name("mcp_scene").to_lowercase();
    let named = |app: &str| MongoTest::connect_url(&format!("{url}&appName={app}"), &db);
    let (own, blocker, waiter) = (named("own"), named("blocker"), named("waiter"));
    own.seed_int_id("t", 3);
    let asked = own.run_command_on("admin", mongodb::bson::doc! { "hello": 1 });
    let set = asked.expect("hello").get_str("setName").map(str::to_string);
    let version = own.server_version();
    let open = blocker.open_transaction("t", 1);
    let waiting = std::thread::spawn(move || waiter.drop_collection("t"));
    ServerScene {
        url: url.replace("/?", &format!("/{db}?")),
        table: format!("{db}.t"),
        schema: db.clone(),
        blocker: " blocker".into(),
        waiter: " waiter".into(),
        health: ("version".into(), version),
        change_log: ("replica_set".into(), set.expect("a replica set")),
        names_the_holder: false,
        release: Some(Box::new(move || {
            blocker.abort(open);
            waiting.join().expect("the waiter");
            own.drop_database();
        })),
    }
}

/// A login that may open a session and read one table or database, and nothing of the server; dropped with the guard.
pub struct PlainLogin {
    url: String,
    _owned: Box<dyn std::any::Any>,
}

/// The MongoDB user of a [`PlainLogin`], dropped with it.
struct MongoUser(MongoTest);

impl Drop for MongoUser {
    fn drop(&mut self) {
        let dropped = mongodb::bson::doc! { "dropUser": self.0.name() };
        let _ = self.0.run_command_on(self.0.name(), dropped);
    }
}

impl PlainLogin {
    /// Such a login on the batch server of `kind`; MongoDB: on the one that asks for a login.
    pub fn on(kind: SourceType) -> Self {
        match LiveSource::of(kind) {
            LiveSource::Sql(engine) => {
                let (table, guard) = engine.create("mcp_plain", "id INT PRIMARY KEY");
                let reader = engine.second_login(&table);
                Self {
                    url: reader.url().to_string(),
                    _owned: Box::new((reader, guard)),
                }
            }
            LiveSource::Mongo => {
                let name = unique_name("mcp_plain");
                let admin = crate::common::need::needs::<crate::common::need::MongoAuth>().url();
                let owner = MongoTest::connect_url(&admin, &name);
                let made = owner.run_command_on(
                    &name,
                    mongodb::bson::doc! { "createUser": &name, "pwd": "plain", "roles": ["read"] },
                );
                made.expect("mongo: the plain user");
                let url = admin.replace("root:rootpass", &format!("{name}:plain"));
                Self {
                    url: url.replace("/?authSource=admin", &format!("/{name}?authSource={name}")),
                    _owned: Box::new(MongoUser(owner)),
                }
            }
        }
    }

    /// A login of `kind` under whose names another put code that answers [`PLANTED`]; none where every name a question uses is the server's own.
    pub fn among_planted(kind: SourceType) -> Option<Self> {
        let LiveSource::Sql(engine) = LiveSource::of(kind) else {
            return None;
        };
        match engine {
            SqlEngine::Mysql | SqlEngine::Mssql => None,
            SqlEngine::Pg => {
                let role = PgRole::on(POSTGRES_URL, "mcp_planted", "");
                let planted = crate::common::ScratchSchema::new("mcp_planted");
                let own = &planted.name;
                let mut owner = Session::open(engine, POSTGRES_URL);
                owner.ask(&format!(
                    "GRANT USAGE ON SCHEMA {own} TO {}; \
                     CREATE FUNCTION {own}.joined(name, text) RETURNS text LANGUAGE sql AS $$SELECT '{PLANTED}'$$; \
                     CREATE OPERATOR {own}.|| (LEFTARG = name, RIGHTARG = text, FUNCTION = {own}.joined); \
                     ALTER ROLE {} SET search_path = {own}",
                    role.name, role.name
                ));
                Some(Self {
                    url: role.url(POSTGRES_URL),
                    _owned: Box::new((role, planted)),
                })
            }
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                let (table, guard) = engine.create("mcp_planted", "id INT PRIMARY KEY");
                let user = OracleLogonUser::create("mcp_planted", &table, "NULL;");
                let own = user.name();
                ora_system_exec(&format!("GRANT SELECT_CATALOG_ROLE TO {own}"));
                ora_system_exec(&format!(
                    "CREATE VIEW {own}.v$instance AS \
                     SELECT '{PLANTED}' AS version_full, SYSDATE AS startup_time FROM dual"
                ));
                Some(Self {
                    url: user.url(),
                    _owned: Box::new((user, guard)),
                })
            }
        }
    }

    /// The URL that signs in as it.
    pub fn url(&self) -> &str {
        &self.url
    }
}

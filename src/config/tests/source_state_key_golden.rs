//! The persisted source state key: the exact bytes the current code stores, for every engine and URL shape.

use super::*;
use crate::config::SourceType::{Mongo, Mssql, Mysql, Oracle, Postgres};
use crate::config::{canonical_source_key, source_state_key};

const URL_KEYS: &[(SourceType, &str, &str)] = &[
    (
        Postgres,
        "postgresql://u:secret@Db.host:5432/app?sslmode=require",
        "postgres://db.host:5432/app",
    ),
    (
        Postgres,
        "postgres://db.host/app",
        "postgres://db.host:5432/app",
    ),
    (
        Postgres,
        "postgresql://db.host:/app",
        "postgres://db.host:5432/app",
    ),
    (Postgres, "postgresql://db.host", "postgres://db.host:5432"),
    (
        Postgres,
        "postgresql://[::1]/app",
        "postgres://[::1]:5432/app",
    ),
    (
        Postgres,
        "postgresql://[::1]:6000/app",
        "postgres://[::1]:6000/app",
    ),
    (Postgres, "postgresql:///app", "postgres:///app"),
    (
        Postgres,
        "postgresql://u@h1:5433,h2/app",
        "postgres://h1:5433,h2:5432/app",
    ),
    (
        Postgres,
        "postgresql://u:p%40ss@h/app%20x",
        "postgres://h:5432/app%20x",
    ),
    (
        Postgres,
        "postgresql://u:pa/ss@h/db",
        "postgres://h:5432/db",
    ),
    (
        Postgres,
        "postgresql://app:k?9@h1:5432/a",
        "postgres://h1:5432/a",
    ),
    (
        Postgres,
        "postgresql://app:k#9@h2:5432/b",
        "postgres://h2:5432/b",
    ),
    (
        Postgres,
        "postgresql://h/Sales_DB?options=-csearch_path%3Dsales#frag",
        "postgres://h:5432/sales_db",
    ),
    (Postgres, "postgresql://h:5432/db/", "postgres://h:5432/db"),
    (
        Postgres,
        "POSTGRESQL://U:P@HOST.Example.COM:5432/MyDb",
        "postgres://host.example.com:5432/mydb",
    ),
    (
        Postgres,
        "postgresql://u@h/db?application_name=svc@corp",
        "postgres://h:5432/db",
    ),
    (
        Postgres,
        "host=h port=5432 dbname=db user=u password=p@ss",
        "postgres://host=h port=5432 dbname=db user=u password=***",
    ),
    (
        Postgres,
        "host=h dbname=db password='a b'",
        "postgres://host=h dbname=db password=***",
    ),
    (
        Postgres,
        "postgresql://h\u{e9}llo.example/donn\u{e9}es",
        "postgres://héllo.example:5432/données",
    ),
    (
        Postgres,
        "postgresql://h/D\u{130}B",
        "postgres://h:5432/di\u{307}b",
    ),
    (Postgres, "postgresql://u:p@h:5432/", "postgres://h:5432"),
    (Postgres, "postgresql://", "postgres://"),
    (Postgres, "not a url", "postgres://not a url"),
    (Postgres, "", "postgres://"),
    (
        Postgres,
        "postgresql://u:p@h/db?x=a:b@c",
        "postgres://h:5432/db",
    ),
    (
        Mysql,
        "mysql://u:pw@db.host/app",
        "mysql://db.host:3306/app",
    ),
    (
        Mysql,
        "mysql://u:pw@Db.Host:3306/app",
        "mysql://db.host:3306/app",
    ),
    (
        Mysql,
        "mysql://root@127.0.0.1:3307/Shop?ssl-mode=required",
        "mysql://127.0.0.1:3307/shop",
    ),
    (
        Mysql,
        "mysql://u:p@h1:3306,h2/db",
        "mysql://h1:3306,h2:3306/db",
    ),
    (Mysql, "mysql://u:p%23w@h/db%20x", "mysql://h:3306/db%20x"),
    (Mysql, "mysql://u:pa#ss@h:3306/db", "mysql://h:3306/db"),
    (Mysql, "mysql://h", "mysql://h:3306"),
    (
        Mysql,
        "mysql://[2001:db8::1]/db",
        "mysql://[2001:db8::1]:3306/db",
    ),
    (
        Mysql,
        "mysql://u@h/db?charset=utf8mb4#f@x",
        "mysql://h:3306/db",
    ),
    (Mysql, "postgresql://h/db", "mysql://h:3306/db"),
    (Mssql, "sqlserver://u:pw@h:1433/db", "mssql://h:1433/db"),
    (Mssql, "sqlserver://u:pw@h/db", "mssql://h:1433/db"),
    (Mssql, "mssql://h/db", "mssql://h:1433/db"),
    (
        Mssql,
        "sqlserver://127.0.0.1:1;databaseName=app;user=sa;password=p@Sekret9;encrypt=true",
        "mssql://127.0.0.1:1;databasename=app;user=sa;password=***;encrypt=true",
    ),
    (
        Mssql,
        "sqlserver://h;databaseName=App;integratedSecurity=true",
        "mssql://h;databasename=app;integratedsecurity=true",
    ),
    (
        Mssql,
        "sqlserver://h\\inst:1433;databaseName=x",
        "mssql://h\\inst:1433;databasename=x",
    ),
    (
        Mssql,
        "Server=tcp:h,1433;Database=app",
        "mssql://server=tcp:h,1433;database=app",
    ),
    (
        Mssql,
        "Server=tcp:h,1433;Database=app;User Id=sa;Password=p@ss",
        "mssql://server=tcp:h,1433;database=app;user id=sa;password=***",
    ),
    (
        Mssql,
        "sqlserver://sa:Qm4/Tz8@h:1433/db",
        "mssql://h:1433/db",
    ),
    (
        Mssql,
        "sqlserver://u:p@h:1434/db?encrypt=true",
        "mssql://h:1434/db",
    ),
    (Oracle, "oracle://u:pw@h/XEPDB1", "oracle://h:1521/xepdb1"),
    (
        Oracle,
        "oracle://u:pw@h:1521/XEPDB1",
        "oracle://h:1521/xepdb1",
    ),
    (Oracle, "ORACLE://h/d", "oracle://h:1521/d"),
    (Oracle, "oracle://h:1522/SVC?x=y", "oracle://h:1522/svc"),
    (Oracle, "oracle://h/", "oracle://h:1521"),
    (
        Oracle,
        "oracle://u:p@h:1521/ORCL.example.com",
        "oracle://h:1521/orcl.example.com",
    ),
    (
        Oracle,
        "oracle://u:p@h1,h2:1522/svc",
        "oracle://h1:1521,h2:1522/svc",
    ),
    (Oracle, "oracle://u:p%40w@h/svc", "oracle://h:1521/svc"),
    (
        Mongo,
        "mongodb://u:pw@a,b:27018,c/app?replicaSet=rs0",
        "mongo://a:27017,b:27018,c:27017/app",
    ),
    (Mongo, "mongodb://u:pw@h:27017/app", "mongo://h:27017/app"),
    (
        Mongo,
        "mongodb+srv://u:pw@cluster0.abc.mongodb.net/app?retryWrites=true",
        "mongo://cluster0.abc.mongodb.net:27017/app",
    ),
    (Mongo, "mongodb://h", "mongo://h:27017"),
    (Mongo, "mongodb://h/?authSource=admin", "mongo://h:27017"),
    (Mongo, "mongodb://u:p%2Fw@h/db", "mongo://h:27017/db"),
    (Mongo, "mongodb://u:pw@h:27018/Db#f", "mongo://h:27018/db"),
    (Mongo, "mongodb://[::1]/db", "mongo://[::1]:27017/db"),
];

const STRUCTURED_KEYS: &[(&str, &str)] = &[
    (
        "type: postgres\nhost: db.host\nuser: u\npassword: pw\ndatabase: app",
        "postgres://db.host:5432/app",
    ),
    (
        "type: postgres\nhost: Db.Host\nport: 5433\nuser: u\ndatabase: App",
        "postgres://db.host:5433/app",
    ),
    (
        "type: postgres\nhost: '::1'\nuser: u\ndatabase: app",
        "postgres://[::1]:5432/app",
    ),
    (
        "type: postgres\nhost: '[::1]'\nport: 6000\nuser: u\ndatabase: app",
        "postgres://[::1]:6000/app",
    ),
    (
        "type: postgres\nhost: h\nuser: 'a b@c'\npassword: 'p@ss:w/rd#?'\ndatabase: 'd b'",
        "postgres://h:5432/d b",
    ),
    (
        "type: postgres\nhost: h\nuser: u\ndatabase: 'db?x=y#z'",
        "postgres://h:5432/db",
    ),
    (
        "type: mysql\nhost: db.host\nuser: root\npassword: pw\ndatabase: shop",
        "mysql://db.host:3306/shop",
    ),
    (
        "type: mysql\nhost: DB.host\nport: 3307\nuser: u\ndatabase: Shop",
        "mysql://db.host:3307/shop",
    ),
    (
        "type: mysql\nhost: h\nuser: 'a b@c'\npassword: 'p@ss:w/rd'\ndatabase: 'd b'",
        "mysql://h:3306/d b",
    ),
    (
        "type: mssql\nhost: db.host\nuser: sa\npassword: pw\ndatabase: app",
        "mssql://db.host:1433/app",
    ),
    (
        "type: mssql\nhost: DB.Host\nport: 1434\nuser: sa\ndatabase: App",
        "mssql://db.host:1434/app",
    ),
    (
        "type: oracle\nhost: db.host\nuser: u\npassword: pw\ndatabase: XEPDB1",
        "oracle://db.host:1521/xepdb1",
    ),
    (
        "type: oracle\nhost: db.host\nport: 1522\nuser: u\ndatabase: ORCL.example.com",
        "oracle://db.host:1522/orcl.example.com",
    ),
    (
        "type: mongo\nhost: db.host\nuser: u\npassword: pw\ndatabase: app",
        "mongo://db.host:27017/app",
    ),
    (
        "type: mongo\nhost: DB.host\nport: 27018\nuser: u\ndatabase: App",
        "mongo://db.host:27018/app",
    ),
    (
        "type: mongo\nhost: h\nuser: u\npassword: 'p@ss'\ndatabase: 'ap p'",
        "mongo://h:27017/ap p",
    ),
    (
        "type: mysql\nhost: h\nuser: 'j\u{fc}rgen'\ndatabase: 'd\u{e9}j\u{e0}'",
        "mysql://h:3306/déjà",
    ),
];

const ENV_URLS: &[(SourceType, &str, &str)] = &[
    (
        Postgres,
        "postgresql://u:pw@Env.Host/app",
        "postgres://env.host:5432/app",
    ),
    (
        Mysql,
        "mysql://u:pw@Env.Host:3307/app",
        "mysql://env.host:3307/app",
    ),
    (
        Mssql,
        "sqlserver://u:pw@Env.Host/app",
        "mssql://env.host:1433/app",
    ),
    (
        Oracle,
        "oracle://u:pw@Env.Host/XEPDB1",
        "oracle://env.host:1521/xepdb1",
    ),
    (
        Mongo,
        "mongodb://u:pw@Env.Host/app",
        "mongo://env.host:27017/app",
    ),
];

const STORED_KEYS: &[(&str, &str)] = &[
    ("postgres://h/db", "postgres://h:5432/db"),
    ("postgres://h:5432/db", "postgres://h:5432/db"),
    ("postgres://h:6000/db", "postgres://h:6000/db"),
    ("mysql://h/db", "mysql://h:3306/db"),
    ("mssql://h/db", "mssql://h:1433/db"),
    ("oracle://h/db", "oracle://h:1521/db"),
    (
        "mongo://a,b:27018,c/db",
        "mongo://a:27017,b:27018,c:27017/db",
    ),
    ("mongo://h", "mongo://h:27017"),
    ("postgres://", "postgres://"),
    ("postgres:///db", "postgres:///db"),
    ("postgres://[::1]/db", "postgres://[::1]:5432/db"),
    ("postgres://h:/db", "postgres://h:5432/db"),
    ("Postgres://h/db", "Postgres://h/db"),
    ("POSTGRES://h/db", "POSTGRES://h/db"),
    ("postgresql://h/db", "postgresql://h/db"),
    ("sqlserver://h/db", "sqlserver://h/db"),
    ("mongodb://h/db", "mongodb://h/db"),
    ("sqlite://h/db", "sqlite://h/db"),
    ("pg/db", "pg/db"),
    ("", ""),
    (
        "mssql://server=tcp:h,1433;database=app",
        "mssql://server=tcp:h,1433;database=app",
    ),
    ("postgres://host=h dbname=db", "postgres://host=h dbname=db"),
    (
        "postgres://h/db?password=secret",
        "postgres://h:5432/db?password=secret",
    ),
    ("mysql://h password=secret/db", "mysql://h password=***"),
];

fn structured(yaml: &str) -> SourceConfig {
    serde_yaml_ng::from_str(yaml).unwrap()
}

#[test]
fn a_url_shape_keeps_the_key_bytes_it_has_always_had() {
    for (engine, url, key) in URL_KEYS {
        assert_eq!(&source_state_key(*engine, url), key, "{engine:?} {url}");
    }
}

#[test]
fn structured_fields_keep_the_key_bytes_they_have_always_had() {
    for (yaml, key) in STRUCTURED_KEYS {
        assert_eq!(&structured(yaml).try_state_key().unwrap(), key, "{yaml}");
    }
}

#[test]
fn an_env_substituted_url_keeps_the_key_bytes_it_has_always_had() {
    const URL_VAR: &str = "RIVET_GOLDEN_KEY_URL";
    const HOST_VAR: &str = "RIVET_GOLDEN_KEY_HOST";
    #[expect(clippy::undocumented_unsafe_blocks)]
    unsafe {
        std::env::set_var(HOST_VAR, "Env.Host")
    };
    for (engine, url, key) in ENV_URLS {
        #[expect(clippy::undocumented_unsafe_blocks)]
        unsafe {
            std::env::set_var(URL_VAR, url)
        };
        let by_env = structured(&format!("type: {}\nurl_env: {URL_VAR}", engine.label()));
        assert_eq!(&by_env.try_state_key().unwrap(), key, "url_env {url}");
        let templated = url.replace("Env.Host", &format!("${{{HOST_VAR}}}"));
        let inline = structured(&format!("type: {}\nurl: '{templated}'", engine.label()));
        assert_eq!(&inline.try_state_key().unwrap(), key, "url {templated}");
    }
    #[expect(clippy::undocumented_unsafe_blocks)]
    unsafe {
        std::env::remove_var(URL_VAR)
    };
    #[expect(clippy::undocumented_unsafe_blocks)]
    unsafe {
        std::env::remove_var(HOST_VAR)
    };
}

#[test]
fn a_stored_key_is_read_back_in_the_spelling_it_has_always_been_given() {
    for (stored, canonical) in STORED_KEYS {
        assert_eq!(&canonical_source_key(stored), canonical, "{stored}");
    }
}

#[test]
fn the_url_corpus_keeps_the_key_bytes_it_has_always_had() {
    let engine_of = |name: &str| match name {
        "postgres" => Postgres,
        "mysql" => Mysql,
        "mssql" => Mssql,
        "oracle" => Oracle,
        "mongo" => Mongo,
        other => panic!("unknown engine {other}"),
    };
    let mut rows = 0;
    for line in include_str!("source_state_key_corpus.tsv").lines() {
        let [engine, url, key] = line.split('\t').collect::<Vec<_>>()[..] else {
            panic!("malformed golden row {line:?}");
        };
        assert_eq!(
            source_state_key(engine_of(engine), url),
            key,
            "{engine} {url}"
        );
        rows += 1;
    }
    assert_eq!(rows, 3465);
}

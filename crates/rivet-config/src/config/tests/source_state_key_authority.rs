//! The source state key read through the URL authority: unchanged from the legacy reading unless an `@` follows the authority.

use crate::config::{SourceType, canonical_source_key, source_state_key};
use crate::url_text::corpus::{SOURCES, at_after_authority, legacy_after_userinfo, urls};
use crate::url_text::{authority, is_host_list};

/// The state key of `url` the way main built it before the authority seam.
fn legacy_key(engine: SourceType, url: &str) -> String {
    let url = crate::redact::redact_keyword_passwords(url);
    let rest = legacy_after_userinfo(&url);
    let rest = rest.split_once("://").map_or(rest, |_| rest);
    let at_host = rest.split(['?', '#']).next().unwrap_or(rest);
    let key = format!("{}://{}", engine.key_name(), at_host.trim_end_matches('/')).to_lowercase();
    canonical_source_key(&key)
}

#[test]
fn a_state_key_is_the_legacy_key_wherever_no_at_follows_the_authority() {
    let mut same = 0;
    for (engine, scheme) in SOURCES {
        for url in urls(scheme) {
            let (new, old) = (source_state_key(engine, &url), legacy_key(engine, &url));
            if at_after_authority(&url) {
                continue;
            }
            assert_eq!(new, old, "{url}");
            same += 1;
        }
    }
    assert!(same > 1000, "{same}");
}

#[test]
fn a_state_key_changes_only_where_an_at_follows_the_authority() {
    let mut changed = 0;
    for (engine, scheme) in SOURCES {
        for url in urls(scheme) {
            let (new, old) = (source_state_key(engine, &url), legacy_key(engine, &url));
            if new == old {
                continue;
            }
            let a = authority(&url).unwrap();
            assert!(a.rest.contains('@'), "{url}: {old} -> {new}");
            assert!(!new.contains("corp") && !new.contains("@"), "{url}: {new}");
            changed += 1;
        }
    }
    assert!(changed > 200, "{changed}");
}

#[test]
fn two_hosts_never_share_a_state_key() {
    for (engine, scheme) in SOURCES {
        for url in urls(scheme).iter().filter(|u| {
            let a = authority(u).unwrap();
            u.contains("h1") && (a.userinfo.is_some() || is_host_list(a.hosts))
        }) {
            let other = url.replace("h1", "h9");
            assert_ne!(
                source_state_key(engine, url),
                source_state_key(engine, &other),
                "{url}"
            );
        }
    }
}

#[test]
fn a_raw_slash_password_stays_out_of_the_state_key() {
    for url in [
        "postgresql://u:pa/ss@h/db",
        "postgresql://u:pa?ss@h/db",
        "mysql://u:pa#ss@h:3306/db",
        "sqlserver://sa:Qm4/Tz8@h:1433/db",
    ] {
        let key = source_state_key(SourceType::Postgres, url);
        assert!(
            !key.contains("ss") && !key.contains("Tz8") && !key.contains('@'),
            "{key}"
        );
    }
}

/// Every engine with a URL of it for the credentials `userinfo`, the server `host` and a query.
fn dialled(userinfo: &str, host: &str) -> Vec<(SourceType, String)> {
    SOURCES
        .iter()
        .map(|(engine, scheme)| (*engine, format!("{scheme}://{userinfo}@{host}/db")))
        .collect()
}

/// A `SourceConfig` of `engine` at `url`.
fn source(engine: SourceType, url: &str) -> crate::config::SourceConfig {
    let fields = serde_json::json!({ "type": engine.key_name(), "url": url });
    serde_json::from_value(fields).expect("a source of a type and a url")
}

/// #1321: a password that holds a `pwd=` property does not hide the server from the key, on any engine.
#[test]
fn a_password_holding_a_property_leaves_the_server_in_the_key() {
    for password in [
        "p;pwd=Hidden7",
        "p;password=Hidden7",
        "p pwd=Hidden7",
        "pwd=Hidden7",
    ] {
        for (engine, url) in dialled(&format!("u:{password}"), "h1:7000") {
            let key = source_state_key(engine, &url);
            assert_eq!(
                key,
                format!("{}://h1:7000/db", engine.key_name()),
                "{password}"
            );
            assert_eq!(
                source(engine, &url).try_state_key().unwrap(),
                key,
                "{password}"
            );
        }
    }
}

/// #1321: PostgreSQL ends the credentials at the first `@`, so a raw `/` password and an `@` in the query leave the server in the key.
#[test]
fn a_raw_slash_password_and_an_at_in_the_query_leave_the_server_in_the_key() {
    for password in ["p/w", "p?w", "p#w"] {
        let url = format!("postgresql://u:{password}@h1:7000/db?application_name=svc@corp");
        assert_eq!(
            source_state_key(SourceType::Postgres, &url),
            "postgres://h1:7000/db"
        );
    }
}

/// #1315: a URL its raw separators let be read as two servers is refused by code, names the encoding, and prints no credential.
#[test]
fn a_url_read_as_two_servers_is_refused() {
    let azure = "sqlserver://srv.example:1433;database=db1;user=u@srv;password=Hidden7";
    for (engine, url) in [
        (SourceType::Mssql, azure.to_string()),
        (
            SourceType::Postgres,
            "postgresql://u:Hid/den7@h1/db@h2/db".to_string(),
        ),
    ] {
        let said = source(engine, &url)
            .try_state_key()
            .unwrap_err()
            .to_string();
        assert!(said.contains("two different servers"), "{said}");
        assert!(said.contains("%40"), "{said}");
        assert!(
            !said.contains("Hidden7") && !said.contains("den7"),
            "{said}"
        );
    }
    for (engine, url) in dialled("u%40srv:p%3Bpwd%3Dy", "h1") {
        source(engine, &url).try_state_key().unwrap();
    }
}

/// The superseded key is named only where the key of the same URL changed.
#[test]
fn a_superseded_key_is_the_one_an_earlier_release_stored() {
    for (engine, url) in dialled("u:p;pwd=Hidden7", "h1:7000") {
        let was = source(engine, &url)
            .superseded_state_key()
            .expect("a changed key");
        assert_eq!(was, legacy_key(engine, &url));
        assert!(!was.contains("Hidden7") && !was.contains("h1"), "{was}");
    }
    for (typed, encoded) in [("u:p;pwd=y", "u:p%3Bpwd%3Dy"), ("u:p/w", "u:p%2Fw")] {
        for ((engine, raw), (_, now)) in dialled(typed, "h1:7000")
            .into_iter()
            .zip(dialled(encoded, "h1:7000"))
        {
            let (raw, now) = (format!("{raw}?a=x@corp"), format!("{now}?a=x@corp"));
            assert_eq!(
                source(engine, &now).superseded_state_key(),
                Some(legacy_key(engine, &raw)),
                "{now}"
            );
        }
    }
    for userinfo in ["u:p", "u:p%40w", "u"] {
        for (engine, url) in dialled(userinfo, "h1:7000") {
            assert_eq!(source(engine, &url).superseded_state_key(), None, "{url}");
        }
    }
}

//! Pure readers of the text of a connection URL: its authority, the userinfo a credential mask cuts, and the host list.

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC};

/// Chars to percent-encode in a URL userinfo (user / password) component.
pub const USERINFO: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// The authority of a connection URL: its userinfo, its host list, and the text from the first `/`, `?` or `#` on.
pub struct Authority<'a> {
    pub userinfo: Option<&'a str>,
    pub hosts: &'a str,
    pub rest: &'a str,
}

/// The RFC 3986 authority of a `scheme://…` URL: it ends at the first `/`, `?` or `#`, and the userinfo is what precedes the last `@` inside it; `None` without `://`.
pub fn authority(url: &str) -> Option<Authority<'_>> {
    url.split_once("://")
        .map(|(_, after)| split_authority(after))
}

/// [`authority`] of the text after the scheme.
fn split_authority(after: &str) -> Authority<'_> {
    let (authority, rest) = after.split_at(after.find(['/', '?', '#']).unwrap_or(after.len()));
    match seeded!("url-authority-at-in-query", after, authority).rsplit_once('@') {
        Some((userinfo, hosts)) => Authority {
            userinfo: Some(userinfo),
            hosts,
            rest,
        },
        None => Authority {
            userinfo: None,
            hosts: authority,
            rest,
        },
    }
}

/// The `host[:port][,host:port…]` span of a URL, scheme and userinfo removed; the whole text is the authority when it has no scheme.
pub fn host_port_span(url: &str) -> &str {
    authority(url).unwrap_or_else(|| split_authority(url)).hosts
}

/// Percent-decode URL text; invalid UTF-8 decodes lossily.
pub fn pct_decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s)
        .decode_utf8_lossy()
        .into_owned()
}

/// The password of a `scheme://user:password@` URL as written and percent-decoded when that decodes to text: the forms a client sends on the wire, each once; none when the URL has no password.
pub(crate) fn userinfo_password_forms(url: &str) -> Vec<String> {
    let userinfo = credential_span(url, Mask::Password).and_then(|(start, at)| url.get(start..at));
    let Some((_, written)) = userinfo.and_then(|text| text.split_once(':')) else {
        return Vec::new();
    };
    let mut forms = vec![written.to_string()];
    match percent_encoding::percent_decode_str(written).decode_utf8() {
        Ok(decoded) if decoded != written => forms.push(decoded.into_owned()),
        _ => {}
    }
    forms
}

/// `host[:port]` or `[v6][:port]` split into the host (brackets kept) and its port, `default_port` when none is named; `Err` holds the port text that is no port.
pub fn split_host_port(hosts: &str, default_port: u16) -> Result<(&str, u16), &str> {
    let (host, port) = match hosts
        .strip_prefix('[')
        .and_then(|r| r.split_once(']'))
        .filter(|_| seeded!("url-part-read-raw", false, true))
    {
        Some((v6, tail)) => (
            hosts.get(..v6.len().saturating_add(2)).unwrap_or(hosts),
            tail.strip_prefix(':'),
        ),
        None => match hosts.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (hosts, None),
        },
    };
    match port {
        Some(p) => p.parse::<u16>().map(|port| (host, port)).map_err(|_| p),
        None => Ok((host, default_port)),
    }
}

/// Whether `hosts` reads as a host list: every entry is a name or a bracketed address with an optional numeric port.
pub fn is_host_list(hosts: &str) -> bool {
    hosts.split(',').all(|entry| {
        let name = match entry.strip_prefix('[').and_then(|r| r.split_once(']')) {
            Some((_, tail)) => {
                (tail.is_empty() || tail.strip_prefix(':').is_some_and(is_port)).then_some("")
            }
            None => match entry.rsplit_once(':') {
                Some((name, port)) => is_port(port).then_some(name),
                None => Some(entry),
            },
        };
        name.is_some_and(|n| !n.contains([':', ';', '=', '@']) && !n.contains(char::is_whitespace))
    })
}

/// Whether `port` is empty or all digits.
fn is_port(port: &str) -> bool {
    port.bytes().all(|b| b.is_ascii_digit())
}

/// Which userinfo a credential scrubber masks.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mask {
    Password,
    AnyUserinfo,
}

/// Where a URL's credentials sit in `text`, as (userinfo start, the `@` ending it): the LAST `@` ends it, since a raw password may hold `/ ? # @ :`.
pub fn credential_span(text: &str, mask: Mask) -> Option<(usize, usize)> {
    match mask {
        Mask::Password => password_span(text),
        Mask::AnyUserinfo => any_userinfo_span(text),
    }
}

/// The userinfo of the first `scheme://user:password@` in a whitespace-free word, as (userinfo start, its `@`): the LAST `@` of the word ends it, and a `:` must precede that `@`.
fn password_span(word: &str) -> Option<(usize, usize)> {
    let at = word.rfind('@')?;
    let last_colon = word.get(..at)?.rfind(':')?;
    word.match_indices("://")
        .map(|(scheme_end, _)| (scheme_end, scheme_end.saturating_add(3)))
        .take_while(|(_, userinfo)| *userinfo <= last_colon)
        .find(|(scheme_end, _)| {
            word.bytes()
                .take(*scheme_end)
                .rev()
                .take_while(|b| is_scheme_byte(*b))
                .any(|b| b.is_ascii_alphabetic())
        })
        .map(|(_, userinfo)| (userinfo, at))
}

/// A byte a URL scheme may hold after its first letter.
fn is_scheme_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'+' | b'.' | b'-')
}

/// The userinfo of a `scheme://` URL as (userinfo start, its `@`): the LAST `@` ends it when it sits in the authority or a `:` precedes it.
fn any_userinfo_span(raw: &str) -> Option<(usize, usize)> {
    let (_, rest) = raw.split_once("://")?;
    let scheme = raw.len().saturating_sub(rest.len());
    let (before, _) = rest.rsplit_once('@')?;
    (!before.contains(['/', '?', '#']) || before.contains(':'))
        .then_some((scheme, scheme.saturating_add(before.len())))
}

/// The text of a URL after its userinfo (the host list and path, query included): the RFC 3986 authority decides it, and a host list that is no host list falls back to the credential reading.
pub fn server_and_path(url: &str) -> &str {
    let Some(a) = authority(url) else {
        return url;
    };
    let strict_ok = a.userinfo.is_some() || is_host_list(a.hosts);
    let rest_start = url.len().saturating_sub(a.rest.len());
    if strict_ok {
        let hosts_start = rest_start.saturating_sub(a.hosts.len());
        return url.get(hosts_start..).unwrap_or_default();
    }
    match any_userinfo_span(url) {
        Some((_, at)) => url.get(at.saturating_add(1)..).unwrap_or_default(),
        None => url.split_once("://").map_or(url, |(_, rest)| rest),
    }
}

/// `url` with its user and password written the way they are typed, not percent-encoded; `None` without a userinfo.
pub fn with_typed_credentials(url: &str) -> Option<String> {
    let userinfo = authority(url)?.userinfo?;
    Some(url.replacen(userinfo, &pct_decode(userinfo), 1))
}

/// Where the credentials of a connection URL end.
#[derive(Debug, PartialEq, Eq)]
pub enum CredentialsEnd<'a> {
    /// The text the driver reads as the server and the path.
    Server(&'a str),
    /// The text carries no raw separator that decides it; the masked URL is cut.
    Undisputed,
    /// A raw separator lets the text be read as two different servers.
    Disputed,
}

/// Read where the credentials of `url` end as the driver that dials it does, or say that its raw separators leave two readings; `holds_a_property` answers whether a text holds a `password=` pair.
pub fn credentials_end(url: &str, holds_a_property: impl Fn(&str) -> bool) -> CredentialsEnd<'_> {
    use CredentialsEnd::{Disputed, Server, Undisputed};
    let Some(a) = authority(url) else {
        return Undisputed;
    };
    let path = a.rest.split(['?', '#']).next().unwrap_or(a.rest);
    let Some(userinfo) = a.userinfo else {
        return match is_host_list(a.hosts) {
            true => Undisputed,
            false => raw_password_end(url, holds_a_property),
        };
    };
    let raw_at_in_path = path
        .rsplit_once('@')
        .is_some_and(|(_, after)| a.hosts.is_empty() || after.contains('/'));
    if raw_at_in_path || a.hosts.contains(';') {
        return Disputed;
    }
    match holds_a_property(userinfo) {
        false => Undisputed,
        true if opens_a_property_list(userinfo) => Disputed,
        true => Server(server_and_path(url)),
    }
}

/// Whether `credentials` could be the head of a `host:port;key=value` list instead of a user and a password.
fn opens_a_property_list(credentials: &str) -> bool {
    is_host_list(credentials.split(';').next().unwrap_or(credentials))
}

/// [`credentials_end`] of a URL whose raw password holds a `/`, `?` or `#`: its first `@`, unless a later one could end the password too.
fn raw_password_end(url: &str, holds_a_property: impl Fn(&str) -> bool) -> CredentialsEnd<'_> {
    use CredentialsEnd::{Disputed, Server, Undisputed};
    let after_scheme = url.split_once("://").map_or(url, |(_, after)| after);
    let Some((credentials, server)) = after_scheme.split_once('@') else {
        return Undisputed;
    };
    if holds_a_property(credentials) && opens_a_property_list(credentials) {
        return Disputed;
    }
    match server.contains('@') && !names_a_database(server) {
        true => Disputed,
        false => Server(server),
    }
}

/// Whether `server` reads as `hosts/database?key=…` up to its first `@`, so that `@` belongs to a query value.
fn names_a_database(server: &str) -> bool {
    server.split_once('?').is_some_and(|(at_host, query)| {
        let named = at_host
            .split_once('/')
            .is_some_and(|(hosts, db)| !hosts.is_empty() && is_host_list(hosts) && !db.is_empty());
        named
            && !at_host.contains(['@', '#'])
            && query.split('@').next().is_some_and(|q| q.contains('='))
    })
}

#[cfg(any(test, feature = "testkit"))]
pub(crate) mod corpus {
    /// Every `scheme://userinfo host tail` shape: each userinfo form, host list, path and query/fragment with an `@`.
    pub fn urls(scheme: &str) -> Vec<String> {
        let userinfos = [
            "", "u@", "u:@", "u:pw@", ":pw@", "u:p%40w@", "u:p@w@", "u:p/w@", "u:p?w@", "u:p#w@",
            "u:a:b@",
        ];
        let hosts = ["h1", "h1:5432", "[::1]:5432", "h1:1,h2:2", "h1:"];
        let tails = [
            "",
            "/db",
            "/db/",
            "/db?sslmode=require",
            "/db?application_name=svc@corp",
            "/db?x=a:b@c",
            "/db#frag@x",
            "?k=v@corp",
            "#f@x",
        ];
        let mut out = Vec::new();
        for userinfo in userinfos {
            for host in hosts {
                for tail in tails {
                    out.push(format!("{scheme}://{userinfo}{host}{tail}"));
                }
            }
        }
        out
    }

    /// The schemes of the engines rivet reads.
    pub const SOURCES: [(crate::engine::SourceType, &str); 7] = {
        use crate::engine::SourceType::*;
        [
            (Postgres, "postgresql"),
            (Postgres, "postgres"),
            (Mysql, "mysql"),
            (Mssql, "sqlserver"),
            (Oracle, "oracle"),
            (Mongo, "mongodb"),
            (Mongo, "mongodb+srv"),
        ]
    };

    /// The userinfo-free reading of `url` the way main read it before the authority seam: the last `@` of the text past `://` ended the userinfo when it sat in the authority or a `:` preceded it.
    pub fn legacy_after_userinfo(url: &str) -> &str {
        let Some((_, rest)) = url.split_once("://") else {
            return url;
        };
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        match rest.rsplit_once('@') {
            Some((before, after)) if before.len() < authority_end || before.contains(':') => after,
            _ => rest,
        }
    }

    /// Whether `url` holds an `@` after its authority, the shape main read as a userinfo end.
    pub fn at_after_authority(url: &str) -> bool {
        super::authority(url).is_some_and(|a| a.rest.contains('@'))
    }
}

#[cfg(test)]
mod authority_tests {
    use super::*;

    #[test]
    fn the_authority_ends_at_the_first_slash_question_mark_or_hash() {
        let a = authority("postgresql://u:p@h1:5432/db?x=a@b").unwrap();
        assert_eq!(
            (a.userinfo, a.hosts, a.rest),
            (Some("u:p"), "h1:5432", "/db?x=a@b")
        );
        let a = authority("postgresql://h1:5432/a?application_name=svc@corp").unwrap();
        assert_eq!((a.userinfo, a.hosts), (None, "h1:5432"));
        let a = authority("mysql://u:p@w@h#f@x").unwrap();
        assert_eq!((a.userinfo, a.hosts, a.rest), (Some("u:p@w"), "h", "#f@x"));
        let a = authority("mongodb://a:1,b:2?k=v@c").unwrap();
        assert_eq!((a.userinfo, a.hosts), (None, "a:1,b:2"));
        assert!(authority("no scheme at all@x").is_none());
        assert_eq!(host_port_span("h1:5432/db?x@y"), "h1:5432");
    }

    #[test]
    fn the_userinfo_password_forms_hold_each_distinct_wire_form_once() {
        let forms = |url| userinfo_password_forms(url);
        assert_eq!(forms("postgresql://u:plain@h/db"), vec!["plain"]);
        assert_eq!(forms("postgresql://u:p%40ss@h/db"), vec!["p%40ss", "p@ss"]);
        assert_eq!(forms("postgresql://u:p%FFx@h/db"), vec!["p%FFx"]);
        assert!(forms("postgresql://u@h/db").is_empty());
    }

    #[test]
    fn a_host_list_is_names_with_numeric_ports() {
        for ok in ["h", "h:5432", "h:", "[::1]", "[::1]:5432", "a:1,b,c:3", ""] {
            assert!(is_host_list(ok), "{ok:?}");
        }
        for bad in [
            "u:pa", "u:pw:x", "a;b=c", "h 1", "[::1]x", "[::1]:x", "a:1,u:pa", "u@h",
        ] {
            assert!(!is_host_list(bad), "{bad:?}");
        }
    }

    #[test]
    fn the_credential_span_masks_the_last_at_of_the_text() {
        let any = |u| credential_span(u, Mask::AnyUserinfo);
        let pw = |u| credential_span(u, Mask::Password);
        assert_eq!(any("postgresql://user:pass@host/db"), Some((13, 22)));
        assert_eq!(any("postgresql://user@host/db"), Some((13, 17)));
        assert_eq!(pw("postgresql://user@host/db"), None);
        assert_eq!(pw("postgresql://user:pass@host/db"), Some((13, 22)));
        assert_eq!(any("postgresql://host/db"), None);
        assert_eq!(any("postgresql://host/db?filter=a@b"), None);
        assert_eq!(any("postgresql://u:p/w@host/db"), Some((13, 18)));
        assert_eq!(pw("postgresql://u:p@w@host"), Some((13, 18)));
        assert_eq!(pw("postgresql://u:p@h"), Some((13, 16)));
    }

    #[test]
    fn server_and_path_reads_the_authority_and_falls_back_for_a_non_host_list() {
        assert_eq!(server_and_path("pg://u:p@h:5/db?x@y"), "h:5/db?x@y");
        assert_eq!(
            server_and_path("pg://h1:5/a?x=svc@corp"),
            "h1:5/a?x=svc@corp"
        );
        assert_eq!(server_and_path("pg://u:pa/ss@h/db"), "h/db");
        assert_eq!(server_and_path("pg://u:pa/ss/db"), "u:pa/ss/db");
        assert_eq!(server_and_path("no scheme"), "no scheme");
    }

    /// The end of the credentials for each form a raw separator decides, and each it leaves open.
    #[test]
    fn credentials_end_where_the_driver_ends_them_or_stay_disputed() {
        let end = |rest: &str| {
            let url = format!("pg://{rest}");
            match credentials_end(&url, |s| s.contains("pwd=")) {
                CredentialsEnd::Server(server) => server.to_string(),
                open @ (CredentialsEnd::Undisputed | CredentialsEnd::Disputed) => {
                    format!("{open:?}")
                }
            }
        };
        for (rest, expected) in [
            ("u:p@h/db", "Undisputed"),
            ("u@srv;database=x", "Disputed"),
            ("u:p@h/a@b/c", "Disputed"),
            ("u:p;pwd=y@h/db", "h/db"),
            ("u:1234;pwd=y@h/db", "Disputed"),
            ("u:p/w@h/db", "h/db"),
            ("u:p/w;pwd=y@h/db", "h/db"),
            ("u:1;pwd=y/z@h/db", "Disputed"),
            ("u:p/w@h/db?k=v@y", "h/db?k=v@y"),
            ("u:p/w@h/db?kv@y", "Disputed"),
            ("u:p/w@h/?k=v@y", "Disputed"),
            ("u:p/w@/db?k=v@y", "Disputed"),
            ("u:p/w@h:x/db?k=v@y", "Disputed"),
            ("u:p/w@h?k=v@y", "Disputed"),
        ] {
            assert_eq!(end(rest), expected, "{rest}");
        }
    }

    #[test]
    fn typed_credentials_replace_the_encoded_userinfo_only() {
        assert_eq!(
            with_typed_credentials("pg://u:p%3Bw@h/a%20b?x=p%3Bw").as_deref(),
            Some("pg://u:p;w@h/a%20b?x=p%3Bw")
        );
        assert_eq!(with_typed_credentials("pg://h/db"), None);
    }

    /// The engines whose driver parses the URL read a portless bracketed host and a percent-encoded database as the hand-rolled readers now do.
    #[test]
    fn the_driver_parsed_engines_read_a_portless_bracketed_host_and_an_encoded_database() {
        use std::str::FromStr;
        let pg = postgres::Config::from_str("postgresql://u:p@[::1]/Sales%20DB").unwrap();
        assert_eq!(pg.get_dbname(), Some("Sales DB"));
        assert_eq!(pg.get_ports(), &[5432]);
        assert_eq!(format!("{:?}", pg.get_hosts()), "[Tcp(\"::1\")]");

        let my = mysql::Opts::from_url("mysql://u:p@[::1]/Sales%20DB").unwrap();
        assert_eq!(my.get_db_name(), Some("Sales DB"));
        assert_eq!(
            (my.get_ip_or_hostname().as_ref(), my.get_tcp_port()),
            ("[::1]", 3306)
        );

        let rt = tokio::runtime::Runtime::new().unwrap();
        let mongo = rt
            .block_on(async {
                mongodb::options::ClientOptions::parse("mongodb://u:p@[::1]/sales%5Fdb").await
            })
            .unwrap();
        assert_eq!(mongo.default_database.as_deref(), Some("sales_db"));
        assert_eq!(mongo.hosts[0].to_string(), "::1:27017");
    }

    /// Where the credentials end is found in time linear in the URL, whatever separators the password repeats.
    #[test]
    fn the_end_of_a_long_password_is_found_in_linear_time() {
        use crate::test_budget::{SCALE, SMALL, linear_cost};
        for unit in ["p;pwd=y ", "p/w?a=b", "@;/?#=", "pwd = "] {
            let url = move |bytes: usize| {
                let password = unit.repeat(bytes / unit.len());
                format!("postgresql://u:{password}@h/db?a=b@c")
            };
            let (small, large) = linear_cost(unit, url(SMALL), url(SMALL * SCALE), |url| {
                credentials_end(url, |text| text.contains("pwd")) == CredentialsEnd::Disputed
            });
            assert_eq!(small, large, "{unit}: the length decides nothing");
        }
    }
}

//! Pure readers of the text of a connection URL: its authority, the userinfo a credential mask cuts, and the host list.

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC};

/// Chars to percent-encode in a URL userinfo (user / password) component.
pub(crate) const USERINFO: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// The authority of a connection URL: its userinfo, its host list, and the text from the first `/`, `?` or `#` on.
pub(crate) struct Authority<'a> {
    pub userinfo: Option<&'a str>,
    pub hosts: &'a str,
    pub rest: &'a str,
}

/// The RFC 3986 authority of a `scheme://…` URL: it ends at the first `/`, `?` or `#`, and the userinfo is what precedes the last `@` inside it; `None` without `://`.
pub(crate) fn authority(url: &str) -> Option<Authority<'_>> {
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
pub(crate) fn host_port_span(url: &str) -> &str {
    authority(url).unwrap_or_else(|| split_authority(url)).hosts
}

/// Percent-decode URL text; invalid UTF-8 decodes lossily.
pub(crate) fn pct_decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s)
        .decode_utf8_lossy()
        .into_owned()
}

/// The password of a `scheme://user:password@` URL as written and percent-decoded when that decodes to text: the forms a client sends on the wire, each once; none when the URL has no password.
pub(crate) fn userinfo_password_forms(url: &str) -> Vec<String> {
    let Some((start, at)) = credential_span(url, Mask::Password) else {
        return Vec::new();
    };
    let Some((_, written)) = url[start..at].split_once(':') else {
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
pub(crate) fn split_host_port(hosts: &str, default_port: u16) -> Result<(&str, u16), &str> {
    let (host, port) = match hosts
        .strip_prefix('[')
        .and_then(|r| r.split_once(']'))
        .filter(|_| seeded!("url-part-read-raw", false, true))
    {
        Some((v6, tail)) => (&hosts[..v6.len() + 2], tail.strip_prefix(':')),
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
fn is_host_list(hosts: &str) -> bool {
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
pub(crate) enum Mask {
    Password,
    AnyUserinfo,
}

/// Where a URL's credentials sit in `text`, as (userinfo start, the `@` ending it): the LAST `@` ends it, since a raw password may hold `/ ? # @ :`.
pub(crate) fn credential_span(text: &str, mask: Mask) -> Option<(usize, usize)> {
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
        .map(|(scheme_end, _)| (scheme_end, scheme_end + 3))
        .take_while(|(_, userinfo)| *userinfo <= last_colon)
        .find(|(scheme_end, _)| {
            word.as_bytes()[..*scheme_end]
                .iter()
                .rev()
                .take_while(|b| is_scheme_byte(**b))
                .any(u8::is_ascii_alphabetic)
        })
        .map(|(_, userinfo)| (userinfo, at))
}

/// A byte a URL scheme may hold after its first letter.
fn is_scheme_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'+' | b'.' | b'-')
}

/// The userinfo of a `scheme://` URL as (userinfo start, its `@`): the LAST `@` ends it when it sits in the authority or a `:` precedes it.
fn any_userinfo_span(raw: &str) -> Option<(usize, usize)> {
    let scheme = raw.find("://")? + 3;
    let rest = &raw[scheme..];
    let at = rest.rfind('@')?;
    let before = &rest[..at];
    (!before.contains(['/', '?', '#']) || before.contains(':')).then_some((scheme, scheme + at))
}

/// Whether `authority` (userinfo included) is a `host[:port];key=value…` property list: every token before its last `@` after the first is a pair, and `has_password` finds a keyword password on either side of that `@`.
fn is_property_list(authority: &str, hosts: &str, has_password: &impl Fn(&str) -> bool) -> bool {
    let before = &authority[..(authority.len() - hosts.len()).saturating_sub(1)];
    let mut tokens = before.split(|c: char| c == ';' || c.is_whitespace());
    let head = tokens.next().unwrap_or("");
    seeded!("source-key-keyword-password-at", false, true)
        && !is_host_list(hosts)
        && (is_host_list(head) || head.contains('='))
        && tokens.all(|t| t.contains('='))
        && (has_password(hosts) || has_password(before))
}

/// The text of a URL after its userinfo (the host list and path, query included): the RFC 3986 authority decides it, a property list has no userinfo, an empty host list is read through the last `@` of the path, and a host list that is no host list falls back to the credential reading.
pub(crate) fn server_and_path(url: &str, has_password: impl Fn(&str) -> bool) -> &str {
    let Some(a) = authority(url) else {
        return url;
    };
    let rest_start = url.len() - a.rest.len();
    let hosts_start = rest_start - a.hosts.len();
    let scheme_end = url.find("://").map_or(0, |i| i + 3);
    if a.userinfo.is_some()
        && is_property_list(&url[scheme_end..rest_start], a.hosts, &has_password)
    {
        return &url[scheme_end..];
    }
    if a.userinfo.is_some() && a.hosts.is_empty() {
        let path = a.rest.split(['?', '#']).next().unwrap_or(a.rest);
        return match seeded!("source-key-cut-before-mask", None, path.rfind('@')) {
            Some(at) => &url[rest_start + at + 1..],
            None => &url[hosts_start..],
        };
    }
    if a.userinfo.is_some() || is_host_list(a.hosts) {
        return &url[hosts_start..];
    }
    match any_userinfo_span(url) {
        Some((_, at)) => &url[at + 1..],
        None => &url[scheme_end..],
    }
}

#[cfg(test)]
pub(crate) mod corpus {
    /// Every `scheme://userinfo host tail` shape: each userinfo form, host list, path and query/fragment with an `@`.
    pub(crate) fn urls(scheme: &str) -> Vec<String> {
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
    pub(crate) const SOURCES: [(crate::config::SourceType, &str); 7] = {
        use crate::config::SourceType::*;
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
    pub(crate) fn legacy_after_userinfo(url: &str) -> &str {
        let Some(scheme) = url.find("://").map(|i| i + 3) else {
            return url;
        };
        let rest = &url[scheme..];
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        match rest.rfind('@') {
            Some(at) if at < authority_end || rest[..at].contains(':') => &url[scheme + at + 1..],
            _ => rest,
        }
    }

    /// Whether `url` holds an `@` after its authority, the shape main read as a userinfo end.
    pub(crate) fn at_after_authority(url: &str) -> bool {
        super::authority(url).is_some_and(|a| a.rest.contains('@'))
    }
}

#[cfg(test)]
mod authority_tests {
    use super::corpus::{SOURCES, at_after_authority, legacy_after_userinfo, urls};
    use super::*;
    use crate::config::source_state_key;

    fn legacy_key(engine: crate::config::SourceType, url: &str) -> String {
        let url = crate::redact::redact_keyword_passwords(url);
        let rest = legacy_after_userinfo(&url);
        let rest = rest.split_once("://").map_or(rest, |_| rest);
        let at_host = rest.split(['?', '#']).next().unwrap_or(rest);
        let key = format!("{engine:?}://{}", at_host.trim_end_matches('/')).to_lowercase();
        crate::config::canonical_source_key(&key)
    }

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
    fn a_state_key_changes_only_where_an_at_follows_a_well_formed_authority() {
        let mut changed = 0;
        for (engine, scheme) in SOURCES {
            for url in urls(scheme) {
                let (new, old) = (source_state_key(engine, &url), legacy_key(engine, &url));
                if new == old {
                    continue;
                }
                let a = authority(&url).unwrap();
                assert!(
                    a.rest.contains('@') && (a.userinfo.is_some() || is_host_list(a.hosts)),
                    "{url}: {old} -> {new}"
                );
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
            let key = source_state_key(crate::config::SourceType::Postgres, url);
            assert!(
                !key.contains("ss") && !key.contains("Tz8") && !key.contains('@'),
                "{key}"
            );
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
        assert_eq!(
            server_and_path("pg://u:p@h:5/db?x@y", crate::redact::has_keyword_password),
            "h:5/db?x@y"
        );
        assert_eq!(
            server_and_path(
                "pg://h1:5/a?x=svc@corp",
                crate::redact::has_keyword_password
            ),
            "h1:5/a?x=svc@corp"
        );
        assert_eq!(
            server_and_path("pg://u:pa/ss@h/db", crate::redact::has_keyword_password),
            "h/db"
        );
        assert_eq!(
            server_and_path("pg://u:pa/ss/db", crate::redact::has_keyword_password),
            "u:pa/ss/db"
        );
        assert_eq!(
            server_and_path("no scheme", crate::redact::has_keyword_password),
            "no scheme"
        );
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
}

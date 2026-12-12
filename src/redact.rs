//! **Layer: Cross-cutting helper** (credential redaction invariant, v0.7.2 P0.3)
//!
//! Single chokepoint for stripping plaintext credential material out of
//! strings that are about to land in operator-visible artifacts: logs,
//! `summary.json` / `summary.md`, the run journal, Slack/webhook payloads,
//! and hard-failure error messages bubbling out of any subcommand.
//!
//! The invariant this module backs:
//!
//! > A credential that the operator passed through `password`,
//! > `*_env`, `*_file`, `credentials_file`, or as an embedded
//! > `user:password@host` URL MUST NOT round-trip into any persisted or
//! > emitted artifact.  When in doubt, redact.
//!
//! Scope:
//! - **Embedded-URL passwords**: `scheme://user:password@host…` →
//!   `scheme://REDACTED@host…`.  This is the only pattern Rivet
//!   round-trips through driver/error context, so it is the single
//!   high-value rewrite.  Patches expand here.
//! - **Keyword/value passwords**: `host=h password=secret dbname=d` (libpq),
//!   `Server=h;Password=secret;` / `PWD=secret` (ADO) and `;password=secret`
//!   (JDBC properties) → `password=***`.
//! - **Known token-shape secrets** (AWS access keys etc.) are *not*
//!   matched on shape today — they shouldn't be in stringified error
//!   context unless the operator passed `--source 'aws_access_key_id=AKIA…'`
//!   by mistake.  If a leak vector is discovered, add it here, write a
//!   regression test, and roll a patch release.
//!
//! What this module does NOT guarantee (documented in [`SECURITY.md`]):
//! - Third-party driver/library output that bypasses our error wrappers.
//! - In-memory secrets — every credential slot holds a [`crate::secret::Secret`],
//!   but anything copied into a `String` along the way may
//!   linger in process memory until allocator reuse.
//! - Secrets the operator captured *outside* Rivet (shell history, env
//!   var dumps, `ps` snapshots) — out of scope.

use aho_corasick::automaton::Automaton;
use aho_corasick::nfa::contiguous::NFA;
use aho_corasick::{Anchored, MatchKind};

/// Replace `user:password@host` userinfo segments in any URL-like
/// substring with `REDACTED@host`.
///
/// Conservative match:
/// - scheme is `[A-Za-z][A-Za-z0-9+.\-]*`
/// - followed by `://`
/// - then a userinfo run of non-whitespace characters containing `:`
///   (i.e. `user:password`)
/// - terminated by the last `@` before whitespace
///
/// A bare `user@host` (no `:`) is preserved verbatim — there's no
/// password to redact, and stripping the username makes log lines
/// harder to triage.  Operators wanting full userinfo redaction can
/// continue to rely on `SourceConfig::redact_for_artifact` for the
/// structural path.
///
/// Idempotent: once-redacted strings pass through unchanged.
pub fn redact_url_passwords(s: &str) -> String {
    apply_edits(s, &url_edits(s))
}

/// The userinfo of every URL word of `s` that holds a password, each replaced by `REDACTED`.
fn url_edits(s: &str) -> Vec<Edit> {
    let mut edits = Vec::new();
    for word in s.split_inclusive(|c: char| c.is_ascii_whitespace()) {
        let span = crate::url_text::credential_span(word, crate::url_text::Mask::Password);
        if let Some(userinfo) = span.and_then(|(start, at)| word.get(start..at)) {
            edits.push(edit_of(s, userinfo, "REDACTED"));
        }
    }
    edits
}

/// Shortest value registered for masking: a shorter one would blank ordinary text.
const MIN_MASKED_LEN: usize = 8;

/// The registered forms and the automaton built from them, rebuilt when a registration adds a form.
struct Registry {
    values: Vec<String>,
    built: Built,
}

/// What the registered values build to: nothing to match, an automaton, or a failure that masks all output.
#[derive(Clone)]
enum Built {
    Empty,
    Ready(std::sync::Arc<NFA>),
    Unbuildable,
}

impl Built {
    /// The state a build outcome puts the registry in, and why a failed build masks everything.
    fn of(outcome: Result<Option<NFA>, impl std::fmt::Display>) -> (Self, Option<String>) {
        match outcome {
            Ok(Some(nfa)) => (Self::Ready(std::sync::Arc::new(nfa)), None),
            Ok(None) => (Self::Empty, None),
            Err(e) => (Self::Unbuildable, Some(e.to_string())),
        }
    }
}

static MASKED: std::sync::Mutex<Registry> = std::sync::Mutex::new(Registry {
    values: Vec::new(),
    built: Built::Empty,
});

/// `encoded` with the hex digits of every percent escape in lower case.
fn lower_hex(encoded: &str) -> String {
    let mut parts = encoded.split('%');
    let head = parts.next().unwrap_or_default().to_string();
    parts.fold(head, |lower, part| {
        let (hex, rest) = part.split_at(2);
        format!("{lower}%{}{rest}", hex.to_ascii_lowercase())
    })
}

/// Chars form encoding leaves as they are besides letters and digits.
const FORM: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'*')
    .remove(b'-')
    .remove(b'.')
    .remove(b'_');

/// The forms of `value` that are masked: the raw text, its percent-encoding (every non-alphanumeric byte, the URL userinfo set rivet writes, form encoding with `+` for a space), each in upper-case and lower-case hex, and its base64 at each byte alignment; none for a value shorter than [`MIN_MASKED_LEN`] bytes or equal to `password` in any case, the word rivet's own remedy hints print.
fn registered_forms(value: &str) -> Vec<String> {
    if value.len() < MIN_MASKED_LEN || value.eq_ignore_ascii_case("password") {
        return Vec::new();
    }
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
    let encoded =
        |set: &'static percent_encoding::AsciiSet| utf8_percent_encode(value, set).to_string();
    let mut forms = vec![value.to_string()];
    let upper = [
        encoded(NON_ALPHANUMERIC),
        encoded(crate::url_text::USERINFO),
        encoded(FORM).replace("%20", "+"),
    ];
    for form in upper {
        for form in [lower_hex(&form), form] {
            if !forms.contains(&form) {
                forms.push(form);
            }
        }
    }
    for run in seeded!(
        "secret-base64-not-registered",
        Vec::new(),
        base64_runs(value)
    ) {
        if !forms.contains(&run) {
            forms.push(run);
        }
    }
    forms
}

/// The base64 text `value` leaves inside a longer stream (a Basic `Authorization` header) at each of the three byte alignments, standard and URL-safe: the characters no neighbouring byte can change.
fn base64_runs(value: &str) -> Vec<String> {
    use base64::Engine as _;
    let mut runs = Vec::new();
    for (lead, skip) in [(0usize, 0usize), (1, 2), (2, 3)] {
        let mut bytes = vec![0u8; lead];
        bytes.extend_from_slice(value.as_bytes());
        let mut text = base64::engine::general_purpose::STANDARD_NO_PAD.encode(&bytes);
        if bytes.len() % 3 != 0 {
            text.pop();
        }
        let run = text.split_off(skip);
        let url_safe = run.replace('+', "-").replace('/', "_");
        for run in [run, url_safe] {
            if run.len() >= MIN_MASKED_LEN && !runs.contains(&run) {
                runs.push(run);
            }
        }
    }
    runs
}

/// Register a credential value so [`redact_secrets`] masks its raw and percent-encoded forms.
pub fn mask_value_in_output(value: &str) {
    register_with(value, automaton);
}

/// [`mask_value_in_output`] over the automaton `build` makes; a failed build is logged once the registry is released, because the logger redacts through it.
fn register_with<E: std::fmt::Display>(
    value: &str,
    build: impl FnOnce(&[String]) -> Result<Option<NFA>, E>,
) {
    let failure = {
        let mut known = crate::sync::lock(&MASKED);
        let before = known.values.len();
        for form in registered_forms(value) {
            if !known.values.contains(&form) {
                known.values.push(form);
            }
        }
        if known.values.len() == before {
            return;
        }
        let (built, failure) = Built::of(build(&known.values));
        known.built = built;
        failure
    };
    if let Some(why) = failure {
        log::error!(
            "redact: the registered values do not fit an automaton ({why}); all output is masked"
        );
    }
}

/// The automaton of the non-empty registered `known` values, none when there are none; an empty pattern would match at every byte and never let the masking pass end.
fn automaton(known: &[String]) -> Result<Option<NFA>, aho_corasick::BuildError> {
    let patterns: Vec<&String> = known.iter().filter(|k| !k.is_empty()).collect();
    if patterns.is_empty() {
        return Ok(None);
    }
    NFA::builder()
        .match_kind(MatchKind::Standard)
        .build(patterns)
        .map(Some)
}

/// `spans` in order with every overlapping pair merged into one; spans that only touch stay apart.
fn merged(mut spans: Vec<(usize, usize)>) -> Vec<(usize, usize)> {
    spans.sort_unstable();
    let mut out: Vec<(usize, usize)> = Vec::new();
    for (start, end) in spans {
        match out.last_mut() {
            Some(last) if start < last.1 => last.1 = last.1.max(end),
            _ => out.push((start, end)),
        }
    }
    out
}

/// The ordered spans of `text` that hold a registered value, overlapping occurrences as one, in one pass over `text`.
fn known_spans(text: &str, nfa: &NFA) -> Vec<(usize, usize)> {
    let Ok(mut state) = nfa.start_state(Anchored::No) else {
        return vec![(0, text.len())];
    };
    let mut spans = Vec::new();
    for (end, byte) in (1..).zip(text.bytes()) {
        state = nfa.next_state(Anchored::No, state, byte);
        let lens: Vec<usize> = if nfa.is_match(state) {
            (0..nfa.match_len(state))
                .map(|i| nfa.pattern_len(nfa.match_pattern(state, i)))
                .collect()
        } else {
            Vec::new()
        };
        spans.extend(lens.into_iter().map(|len| (end - len, end)));
    }
    merged(spans)
}

/// A scanner's replacement of the bytes `start..end` of its input by a token.
type Edit = (usize, usize, &'static str);

/// The edit replacing `part`, a slice of `whole`, by `token`.
fn edit_of(whole: &str, part: &str, token: &'static str) -> Edit {
    #[expect(clippy::as_conversions)]
    let start = part.as_ptr() as usize - whole.as_ptr() as usize;
    (start, start + part.len(), token)
}

/// `text` with each of the ordered, disjoint `edits` applied.
fn apply_edits(text: &str, edits: &[Edit]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    for &(start, end, token) in edits {
        out.push_str(&text[copied..start]);
        out.push_str(token);
        copied = end;
    }
    out.push_str(&text[copied..]);
    out
}

/// `text` with each of the ordered, disjoint `spans` replaced by the mask.
#[cfg(feature = "seeded")]
fn mask_spans(text: &str, spans: &[(usize, usize)]) -> String {
    let edits: Vec<Edit> = spans
        .iter()
        .map(|&(start, end)| (start, end, MASK))
        .collect();
    apply_edits(text, &edits)
}

/// The three scanners, in the order they run, each reading the text the one before left.
const SCANNERS: [fn(&str) -> Vec<Edit>; 3] = [keyword_edits, url_edits, query_edits];

/// `text` through every scanner, then each of the ordered, disjoint `spans` of it masked; a span a scanner's edit cut is dropped, its mask standing in the edit's token.
fn scan_around(text: &str, spans: &[(usize, usize)]) -> String {
    let mut ids = vec![0usize; text.len()];
    for (id, &(start, end)) in spans.iter().enumerate() {
        ids[start..end].fill(id + 1);
    }
    let mut cut = std::collections::HashSet::<usize>::new();
    let mut held = text.to_string();
    for scan in SCANNERS {
        let edits = scan(&held);
        let mut next = Vec::with_capacity(ids.len());
        let mut at = 0;
        for &(start, end, token) in &edits {
            next.extend_from_slice(&ids[at..start]);
            cut.extend(&ids[start..end]);
            next.extend(std::iter::repeat_n(0, token.len()));
            at = end;
        }
        next.extend_from_slice(&ids[at..]);
        (held, ids) = (apply_edits(&held, &edits), next);
    }
    let mut out = String::with_capacity(held.len());
    let mut rest = held.as_str();
    for run in ids.chunk_by(|a, b| a == b) {
        let (piece, tail) = rest.split_at(run.len());
        match run[0] {
            0 => out.push_str(piece),
            id if !cut.contains(&id) => out.push_str(MASK),
            _ => {}
        }
        rest = tail;
    }
    out
}

/// `text` with every registered value it holds, one a mask forms with its neighbours included, replaced by the mask, in one pass: a mask is read again with what follows it.
fn mask_formed(text: &str, nfa: &NFA) -> String {
    let mut pending: Vec<u8> = text.bytes().rev().collect();
    let mut out = Vec::with_capacity(text.len());
    let Ok(start) = nfa.start_state(Anchored::No) else {
        return MASK.to_string();
    };
    let mut states = vec![start];
    while let Some(byte) = pending.pop() {
        let state = nfa.next_state(Anchored::No, states[states.len() - 1], byte);
        out.push(byte);
        states.push(state);
        let lens: Vec<usize> = if nfa.is_match(state) {
            (0..nfa.match_len(state))
                .map(|i| nfa.pattern_len(nfa.match_pattern(state, i)))
                .collect()
        } else {
            Vec::new()
        };
        if let Some(len) = lens.into_iter().max() {
            out.truncate(out.len() - len);
            states.truncate(out.len() + 1);
            pending.extend(MASK.bytes().rev());
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The byte ranges of `text` that the scanners in turn mask reading `text` with the `spans` starred, and the `spans` themselves, merged where they overlap.
fn hidden_ranges(text: &str, spans: &[(usize, usize)]) -> Vec<(usize, usize)> {
    let mut bytes = text.as_bytes().to_vec();
    let mut hidden = vec![false; bytes.len()];
    for &(start, end) in spans {
        bytes[start..end].fill(b'*');
    }
    let mut held = String::from_utf8_lossy(&bytes).into_owned();
    let mut origin: Vec<Option<usize>> = (0..text.len()).map(Some).collect();
    for scan in SCANNERS {
        let edits = scan(&held);
        let mut next = Vec::with_capacity(origin.len());
        let mut at = 0;
        for &(start, end, token) in &edits {
            next.extend_from_slice(&origin[at..start]);
            origin[start..end]
                .iter()
                .flatten()
                .for_each(|&from| hidden[from] = true);
            next.extend(std::iter::repeat_n(None, token.len()));
            at = end;
        }
        next.extend_from_slice(&origin[at..]);
        (held, origin) = (apply_edits(&held, &edits), next);
    }
    let mut ranges = spans.to_vec();
    let mut at = 0;
    for run in hidden.chunk_by(|a, b| a == b) {
        if run[0] {
            ranges.push((at, at + run.len()));
        }
        at += run.len();
    }
    merged(ranges)
}

/// `text` with every registered value masked and every credential a scanner reads in it masked, in the text as it was and in the text with the registered values read as masks.
#[cfg(test)]
fn redact_with(text: &str, known: &[String]) -> String {
    redact_by(text, automaton(known).unwrap().as_ref())
}

/// [`redact_with`] for the values of an automaton, none when none are registered.
fn redact_by(text: &str, nfa: Option<&NFA>) -> String {
    let Some(nfa) = nfa else {
        return scan_around(text, &[]);
    };
    let spans = known_spans(text, nfa);
    if spans.is_empty() {
        return scan_around(text, &spans);
    }
    let masked = seeded!(
        "registered-anchor-masked",
        redact_query_secrets(&redact_url_passwords(&redact_keyword_passwords(
            &mask_spans(text, &spans)
        ))),
        scan_around(text, &hidden_ranges(text, &spans))
    );
    mask_formed(&masked, nfa)
}

/// Compose every redactor; the boundary for driver errors and operator-untrusted text.
pub fn redact_secrets(s: &str) -> String {
    let built = crate::sync::lock(&MASKED).built.clone();
    redact_built(s, &built)
}

/// [`redact_by`] for what the registry built; a failed build masks the whole text.
fn redact_built(text: &str, built: &Built) -> String {
    match built {
        Built::Empty => redact_by(text, None),
        Built::Ready(nfa) => redact_by(text, Some(nfa)),
        Built::Unbuildable => MASK.to_string(),
    }
}

/// `raw` with its keyword/value passwords, its whole userinfo (user included) and its query secrets masked, and whether any was found: the form a persisted plan holds.
pub(crate) fn redact_artifact_url(raw: &str) -> (String, bool) {
    let keyword = redact_keyword_passwords(raw);
    let span = crate::url_text::credential_span(&keyword, crate::url_text::Mask::AnyUserinfo);
    let userinfo = match span {
        Some((start, at)) => format!("{}REDACTED{}", &keyword[..start], &keyword[at..]),
        None => keyword.clone(),
    };
    let query = redact_query_secrets(&userinfo);
    let changed = keyword != raw || span.is_some() || query != userinfo;
    (query, changed)
}

/// The marker a masked keyword/value password is replaced with.
const MASK: &str = "***";

/// Mask the value of every `password=` / `pwd=` pair of a keyword/value connection string (libpq DSN, ADO, `;`-separated JDBC properties).
pub fn redact_keyword_passwords(s: &str) -> String {
    apply_edits(s, &keyword_edits(s))
}

/// The value of every password pair of `s`, each replaced by the mask.
fn keyword_edits(s: &str) -> Vec<Edit> {
    let mut edits = Vec::new();
    let mut stops = s.match_indices([';', '\n', '\r']).peekable();
    let mut copied = 0;
    for (key_start, value_start) in password_pairs(s) {
        if key_start < copied {
            continue;
        }
        while stops.next_if(|(at, _)| *at < value_start).is_some() {}
        let stop = stops.peek().map_or(s.len(), |(at, _)| *at);
        copied = value_start + keyword_value_len(s, key_start, value_start, stop);
        edits.push((value_start, copied, MASK));
    }
    edits
}

/// Whether `s` holds a keyword/value password pair, masked or not.
pub(crate) fn has_keyword_password(s: &str) -> bool {
    password_pairs(s).next().is_some()
}

/// A byte a keyword may be spelled with (`db.password`, `MYSQL_PWD`, `x-passwd`).
fn is_keyword_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-')
}

/// Whether a keyword names a password: it ends in `password`, `passwd` or `pwd`, in any case.
fn is_password_keyword(key: &str) -> bool {
    ["password", "passwd", "pwd"].iter().any(|word| {
        key.len() >= word.len()
            && seeded!(
                "redact-key-cut-at-byte-offset",
                key[key.len() - word.len()..].eq_ignore_ascii_case(word),
                key.as_bytes()[key.len() - word.len()..].eq_ignore_ascii_case(word.as_bytes())
            )
    })
}

/// Every `keyword = value` pair whose keyword names a password, as (keyword start, value start), one per `=` in text order; a URL query pair (`?password=`, `&password=`) is left to [`redact_query_secrets`].
fn password_pairs(s: &str) -> impl Iterator<Item = (usize, usize)> + '_ {
    let bytes = s.as_bytes();
    let is_blank = |b: &&u8| matches!(**b, b' ' | b'\t');
    s.match_indices('=').filter_map(move |(eq, _)| {
        let key_end = eq - bytes[..eq].iter().rev().take_while(is_blank).count();
        let key_start = key_end
            - bytes[..key_end]
                .iter()
                .rev()
                .take_while(|b| is_keyword_byte(**b))
                .count();
        let in_query = key_start > 0 && matches!(bytes[key_start - 1], b'?' | b'&');
        let value_start = eq + 1 + bytes[eq + 1..].iter().take_while(is_blank).count();
        (!in_query && is_password_keyword(&s[key_start..key_end]))
            .then_some((key_start, value_start))
    })
}

/// Length of the value starting at `value_start`, given the first `;` or line break at or after it (`stop`): the longer of its quoted and its unquoted reading, so a quote character that is not a quote in the string's grammar leaks nothing.
fn keyword_value_len(s: &str, key_start: usize, value_start: usize, stop: usize) -> usize {
    let rest = &s[value_start..];
    let quoted = match rest.chars().next() {
        Some('\'') => quoted_value_len(rest, '\''),
        Some('"') => quoted_value_len(rest, '"'),
        Some('{') => quoted_value_len(rest, '}'),
        _ => 0,
    };
    let after_semicolon = s[..key_start].trim_end_matches([' ', '\t']).ends_with(';');
    quoted.max(bare_value_len(rest, stop - value_start, after_semicolon))
}

/// Length of an unquoted value whose first `;` or line break is at `stop`: up to `stop` in a `;`-separated string, else to whichever of the libpq (whitespace) and ADO (`;`) terminators comes later, so neither grammar leaks a tail.
fn bare_value_len(rest: &str, stop: usize, after_semicolon: bool) -> usize {
    let ends_value = |c: char| c == ';' || c.is_whitespace();
    let masked = rest
        .strip_prefix(MASK)
        .is_some_and(|after| after.chars().next().is_none_or(ends_value));
    if masked {
        return MASK.len();
    }
    if after_semicolon {
        return stop;
    }
    let semicolon = if rest[stop..].starts_with(';') {
        stop
    } else {
        0
    };
    unescaped_whitespace(rest).max(semicolon)
}

/// Length of a quoted value including both quotes, honouring `\x` escapes and a doubled closing quote; the whole text when the quote never closes.
fn quoted_value_len(rest: &str, close: char) -> usize {
    let mut chars = rest.char_indices().skip(1).peekable();
    while let Some((i, c)) = chars.next() {
        if c == '\\' {
            chars.next();
        } else if c == close {
            if chars.peek().is_some_and(|(_, next)| *next == close) {
                chars.next();
            } else {
                return i + close.len_utf8();
            }
        }
    }
    rest.len()
}

/// Offset of the first whitespace not escaped by a backslash, or the length of `text`; a backslash never escapes a line break.
fn unescaped_whitespace(text: &str) -> usize {
    let mut chars = text.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        if c == '\\' {
            chars.next_if(|(_, next)| !matches!(next, '\n' | '\r'));
        } else if c.is_whitespace() {
            return i;
        }
    }
    text.len()
}

/// The value of every secret-bearing URL query pair (`?token=`, `&client_secret=`, `sig=`, `sas=`, and any key [`is_password_keyword`] accepts), each replaced by the mask; a percent-encoded key is read decoded.
fn query_edits(s: &str) -> Vec<Edit> {
    const FAMILIES: [&str; 7] = [
        "token",
        "apikey",
        "api_key",
        "api-key",
        "secret",
        "signature",
        "sig",
    ];
    fn is_secret_key(key: &str) -> bool {
        let lower = key.to_ascii_lowercase();
        let family = |f: &str| {
            lower == f
                || (lower.ends_with(f) && lower[..lower.len() - f.len()].ends_with(['_', '-']))
        };
        let keyword = seeded!(
            "query-password-key-by-suffix-family",
            family("password"),
            is_password_keyword(key)
        );
        keyword || FAMILIES.iter().any(|f| family(f)) || lower == "sas"
    }
    let mut edits: Vec<Edit> = Vec::new();
    for (q, _) in s.match_indices(['?', '&']) {
        if edits.last().is_some_and(|&(_, end, _)| q < end) {
            continue;
        }
        let rest = &s[q + 1..];
        #[expect(clippy::as_conversions)]
        let key_end = rest
            .find(|c: char| {
                seeded!(
                    "query-password-key-by-suffix-family",
                    !(c.is_ascii_alphanumeric() || c == '_' || c == '-'),
                    !c.is_ascii() || !(is_keyword_byte(c as u8) || c == '%')
                )
            })
            .unwrap_or(rest.len());
        let key = seeded!(
            "query-secret-percent-key-unmasked",
            std::borrow::Cow::Borrowed(&rest[..key_end]),
            percent_encoding::percent_decode_str(&rest[..key_end]).decode_utf8_lossy()
        );
        if key_end < rest.len() && rest.as_bytes()[key_end] == b'=' && is_secret_key(&key) {
            let after = &rest[key_end + 1..];
            let val_len = after
                .find(|c: char| matches!(c, '&' | '\'' | '"' | ')' | ';') || c.is_whitespace())
                .unwrap_or(after.len());
            edits.push(edit_of(s, &after[..val_len], MASK));
        }
    }
    edits
}

/// Mask the value of every secret-bearing URL query pair, keeping the key's spelling.
pub(crate) fn redact_query_secrets(s: &str) -> String {
    apply_edits(s, &query_edits(s))
}

/// Neutralise terminal-control bytes in text that originates outside the
/// renderer (DB error strings forwarded over IPC, captured child stderr)
/// before it is written to the operator's terminal.
///
/// A malicious or compromised source DB can embed ANSI/OSC escape sequences
/// in an error message (e.g. `ESC ] 0 ; … BEL` to rewrite the window title,
/// `ESC [ 2 J` to clear the screen). Those reach us verbatim through the
/// error-card / child-stderr render paths, so every such string is funnelled
/// through here first (CWE-150). Each dangerous character is replaced with an
/// ASCII-safe `\u{NN}` escape rather than dropped, so the operator still sees
/// that bytes were present without the terminal interpreting them.
///
/// Stripped: the C0 controls `U+0000..=U+001F` (except TAB and LF, the only
/// layout whitespace the renderer relies on — CR is removed because it would
/// reposition the cursor), DEL `U+007F`, and the C1 controls
/// `U+0080..=U+009F`. Operating on `char`s means multi-byte display glyphs
/// (`✓`, `…`, `─`) are preserved intact — their UTF-8 continuation bytes are
/// never examined in isolation.
pub(crate) fn sanitize_terminal(text: &str) -> String {
    let needs_escape = |c: char| {
        #[expect(clippy::as_conversions)]
        let cp = c as u32;
        (cp <= 0x1f && c != '\t' && c != '\n') || cp == 0x7f || (0x80..=0x9f).contains(&cp)
    };
    if !text.chars().any(needs_escape) {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if needs_escape(c) {
            #[expect(clippy::as_conversions)]
            out.push_str(&format!("\\u{{{:02x}}}", c as u32));
        } else {
            out.push(c);
        }
    }
    out
}

/// The scheduler's error object for one failed unit (ADR-0039 D1): the one function every emitter calls.
pub fn error_object(err: &anyhow::Error) -> serde_json::Value {
    use crate::error::{ExitClass, classify_exit, codes, error_code};
    let class = ExitClass::from_code(classify_exit(err)).unwrap_or(ExitClass::Generic);
    let code = error_code(err).and_then(|id| codes::ALL.iter().find(|c| c.id == id));
    serde_json::json!({
        "code": code.map(|c| c.id),
        "kind": code.map(|c| c.kind.name()),
        "class": class.name(),
        "exit_code": class.code(),
        "retryable": class == ExitClass::Retryable,
        "action": code.map(|c| c.action),
        "message": sanitize_terminal(&redact_error(err)),
    })
}

/// Convenience: format an `anyhow::Error` with `{:#}` and redact the
/// result in one call.  Use at the boundary of every error-to-artifact
/// path (`summary.error_message = ...`, `log::error!(... e ...)`).
pub fn redact_error(e: &anyhow::Error) -> String {
    redact_secrets(&format!("{e:#}"))
}

/// Render one log record into a redacted, operator-visible line.
///
/// The module scope names **logs** as a redaction target, but the `log::*`
/// macros bypass the artifact-path redaction that is wired by hand at the
/// error/summary call sites — a `log::warn!("…{e}", e)` whose `e` captured a
/// `scheme://user:password@host` connect error would otherwise print the
/// password to stderr. `main`'s `env_logger` formatter delegates here so the
/// log **sink** itself is the chokepoint: every line, present and future,
/// passes through [`redact_secrets`] with no reliance on each call site
/// remembering to redact. Kept in this module (beside the other redactors) and
/// log-crate-agnostic (`level` is a pre-rendered `&str`) so the wiring is
/// unit-testable without capturing global stderr.
pub fn redacted_log_line(timestamp: &str, level: &str, target: &str, message: &str) -> String {
    redact_secrets(&format!("[{timestamp} {level} {target}] {message}"))
}

/// Install the process logger: `env_logger` on stderr (default `warn`), every
/// line through [`redacted_log_line`], and — while an in-process card renderer
/// owns the screen — routed through its channel so the line lands above the
/// card block instead of between two frames (which duplicated the block).
/// `route` is that channel, handed in by the layer that owns it.
pub fn install_logger(route: LogRoute) {
    use std::io::Write as _;
    let stderr_logger =
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn"))
            .format(|buf, record| {
                let line = redacted_log_line(
                    &buf.timestamp().to_string(),
                    record.level().as_str(),
                    record.target(),
                    &record.args().to_string(),
                );
                writeln!(buf, "{line}")
            })
            .build();
    log::set_max_level(stderr_logger.filter());
    // A second install (a test process that already has a logger) keeps the
    // first; `main` calls this exactly once.
    let _ = log::set_boxed_logger(Box::new(UiRoutedLogger(stderr_logger, route)));
}

/// ERROR-level lines this process has logged.
static ERRORS_LOGGED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// How many ERROR-level lines this process has logged, so a command that reports problems as log lines can refuse to call itself green.
pub fn errors_logged() -> usize {
    ERRORS_LOGGED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Takes a formatted, redacted log line; `false` leaves it to stderr.
pub type LogRoute = fn(String) -> bool;

struct UiRoutedLogger(env_logger::Logger, LogRoute);

impl log::Log for UiRoutedLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        self.0.enabled(metadata)
    }

    fn log(&self, record: &log::Record) {
        if !self.0.matches(record) {
            return;
        }
        if record.level() == log::Level::Error {
            ERRORS_LOGGED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let line = redacted_log_line(
            &chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            record.level().as_str(),
            record.target(),
            &record.args().to_string(),
        );
        if !(self.1)(line) {
            self.0.log(record);
        }
    }

    fn flush(&self) {
        self.0.flush();
    }
}

#[cfg(test)]
mod logger_tests {
    use super::*;

    /// A registered secret is masked wherever it sits in text, raw or percent-encoded; short values, unregistered text and keyed query pairs are untouched.
    #[test]
    fn a_registered_secret_is_masked_by_value_and_neighbours_are_unchanged() {
        let sas = crate::secret::Secret::new("QxRegisteredCanary0123Vm/+");
        sas.mask_in_output();
        crate::secret::Secret::new("short").mask_in_output();
        let text =
            "url: http://h/p?QxRegisteredCanary0123Vm/+ and ?QxRegisteredCanary0123Vm%2F%2B end";
        assert_eq!(redact_secrets(text), "url: http://h/p?*** and ?*** end");
        for same in [
            "short stays short",
            "INSERT INTO t VALUES (?,?) failed",
            "https://h/x?page=2&limit=10",
            "https://acc.blob/x?sv=2020&sig=abc%2F==",
        ] {
            let want = if same.contains("sig=") {
                "https://acc.blob/x?sv=2020&sig=***"
            } else {
                same
            };
            assert_eq!(redact_secrets(same), want, "{same}");
        }
    }
    use log::Log as _;
    use std::sync::{Arc, Mutex};

    /// An `env_logger` at `warn` whose stderr is this buffer, routed as the binary routes it.
    fn logger(sink: Arc<Mutex<Vec<u8>>>) -> UiRoutedLogger {
        struct Sink(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Sink {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let inner = env_logger::Builder::new()
            .filter_level(log::LevelFilter::Warn)
            .target(env_logger::Target::Pipe(Box::new(Sink(sink))))
            .build();
        UiRoutedLogger(inner, crate::cli::LOG_ROUTE)
    }

    /// Every ERROR line the logger writes is counted, a WARN line is not.
    #[test]
    fn the_logger_counts_its_error_lines() {
        // Logs through the routed logger, so it must not run while another test owns the in-process tx.
        let _serial = crate::pipeline::parent_ui::retry_counter_test_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let l = logger(Arc::new(Mutex::new(Vec::new())));
        let before = errors_logged();
        l.log(&record(log::Level::Error, format_args!("one")));
        l.log(&record(log::Level::Error, format_args!("two")));
        assert!(errors_logged() >= before + 2, "two ERROR lines counted");
    }

    fn record<'a>(level: log::Level, args: std::fmt::Arguments<'a>) -> log::Record<'a> {
        log::Record::builder()
            .level(level)
            .target("rivet::t")
            .args(args)
            .build()
    }

    /// The renderer's channel gets the line (formatted + redacted) while one is
    /// installed and stderr stays silent; with none, stderr gets it. A record
    /// under the filter reaches neither.
    #[test]
    fn a_log_line_goes_to_the_renderer_when_one_owns_the_screen_else_to_stderr() {
        // The in-process tx is one global; every test that installs one holds this.
        let _serial = crate::pipeline::parent_ui::retry_counter_test_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let sink = Arc::new(Mutex::new(Vec::new()));
        let lg = logger(sink.clone());
        assert!(lg.enabled(&log::Metadata::builder().level(log::Level::Warn).build()));
        assert!(!lg.enabled(&log::Metadata::builder().level(log::Level::Info).build()));

        let (tx, rx) = std::sync::mpsc::channel();
        crate::pipeline::ipc::install_in_process_tx(tx);
        lg.log(&record(
            log::Level::Warn,
            format_args!("slow mysql://u:pw@h/db"),
        ));
        lg.log(&record(log::Level::Info, format_args!("chatter")));
        crate::pipeline::ipc::clear_in_process_tx();
        #[expect(clippy::wildcard_enum_match_arm)]
        let routed: Vec<String> = rx
            .try_iter()
            .map(|m| match m {
                crate::pipeline::parent_ui::UiMessage::Log(l) => l,
                other => panic!("not a log line: {other:?}"),
            })
            .collect();
        assert_eq!(
            routed.len(),
            1,
            "the WARN routed, the INFO filtered: {routed:?}"
        );
        assert!(
            routed[0].contains("WARN rivet::t] slow") && !routed[0].contains("pw@"),
            "formatted through the redacting line: {}",
            routed[0]
        );
        assert!(
            sink.lock().unwrap().is_empty(),
            "nothing reached stderr while the renderer owned the screen"
        );

        lg.log(&record(
            log::Level::Warn,
            format_args!("after the renderer"),
        ));
        let stderr = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
        assert!(stderr.contains("after the renderer"), "{stderr:?}");
    }
}

#[cfg(test)]
mod tests {

    /// A failed automaton build masks the whole text instead of letting a registered value through.
    #[test]
    fn an_automaton_that_could_not_be_built_masks_all_output() {
        let (built, failure) = Built::of(Err::<Option<NFA>, _>("too many states"));
        assert!(matches!(built, Built::Unbuildable));
        assert_eq!(failure.as_deref(), Some("too many states"));
        assert_eq!(redact_built("plain text", &built), MASK);
        let (empty, none) = Built::of(Ok::<Option<NFA>, String>(None));
        assert!(matches!(empty, Built::Empty) && none.is_none());
        assert_eq!(
            redact_built("plain text", &Built::Empty),
            redact_by("plain text", None)
        );
    }

    /// The name of the probe test the deadlock test runs in a process of its own.
    const BUILD_FAILURE_PROBE: &str = "redact::tests::build_failure_probe";

    /// A failed build is logged with the registry released: the real logger redacts through it, so logging under the lock never returns. Run in a child process because the failed build leaves the whole process masking everything.
    #[test]
    fn a_failed_automaton_build_logs_without_holding_the_registry() {
        let exe = std::env::current_exe().unwrap();
        let mut child = std::process::Command::new(exe)
            .args([
                "--exact",
                BUILD_FAILURE_PROBE,
                "--ignored",
                "--test-threads=1",
            ])
            .env("RUST_LOG", "error")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if std::time::Instant::now() > deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("logging a failed automaton build deadlocked on the registry");
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        };
        assert!(status.success(), "the probe failed: {status}");
        let mut out = String::new();
        std::io::Read::read_to_string(&mut child.stdout.take().unwrap(), &mut out).unwrap();
        assert!(out.contains("1 passed"), "the probe did not run: {out}");
    }

    /// The child side of the deadlock test: it installs the process logger and a failing registry, so only the parent runs it.
    #[test]
    #[ignore = "child of a_failed_automaton_build_logs_without_holding_the_registry"]
    fn build_failure_probe() {
        install_logger(|_| false);
        register_with("a-registered-canary-0123", |_| {
            Err::<Option<NFA>, _>("too many states")
        });
        assert_eq!(redact_secrets("plain text"), MASK);
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 256, ..Default::default()
        })]

        /// The shipped contract, both directions. POSITIVE: a key that IS a
        /// family word, `sas`, or a compound joined by `_`/`-` (access_token,
        /// X-Amz-Signature) is redacted — the secret never survives, non-secret
        /// pairs do, and a second pass changes nothing (idempotence: a matcher
        /// re-triggering on its own `***` would corrupt). NEGATIVE: a GLUED
        /// prefix (`atoken`) is deliberately NOT matched — round-10 chose the
        /// separator boundary to keep diagnostics like Azure's `sv` readable,
        /// and this pins that choice so a future "fix" widening the match is a
        /// conscious contract change, not a drive-by.
        #[test]
        fn suffix_family_contract_redacts_compounds_and_spares_glued_keys(
            family in proptest::sample::select(vec![
                "token", "password", "apikey", "api_key", "api-key",
                "secret", "signature", "sig",
            ]),
            prefix in "[a-z]{1,8}",
            sep in proptest::sample::select(vec!["_", "-"]),
            exact in proptest::prelude::any::<bool>(),
            use_sas in proptest::prelude::any::<bool>(),
            secret in "[A-Za-z0-9]{8,24}",
            tail_sep in proptest::sample::select(vec!["&", ";", "'", "\""]),
        ) {
            // POSITIVE: exact family word, exact `sas`, or a separator-joined
            // compound. All must redact.
            let key = if exact {
                if use_sas { "sas".to_string() } else { family.to_string() }
            } else {
                format!("{prefix}{sep}{family}")
            };
            let text = format!("postgresql://u@h/db?keep=1&{key}={secret}{tail_sep}tail=x");
            let once = redact_query_secrets(&text);
            proptest::prop_assert!(
                !once.contains(&secret),
                "secret `{}` survived redaction of `{}` -> `{}`", secret, text, once
            );
            proptest::prop_assert!(
                once.contains("keep=1") && once.contains("tail=x"),
                "non-secret pairs must survive: `{}` -> `{}`", text, once
            );
            let twice = redact_query_secrets(&once);
            proptest::prop_assert_eq!(&once, &twice, "redaction must be idempotent");

            // NEGATIVE: the same family GLUED to the prefix (no separator) is
            // not a match — the documented FP-avoidance boundary.
            let glued = format!("postgresql://u@h/db?{prefix}{family}={secret}");
            proptest::prop_assume!(family != "password");
            proptest::prop_assert_eq!(
                redact_query_secrets(&glued),
                glued.clone(),
                "a glued key must pass through untouched (the separator boundary \
                 is the contract)"
            );
        }
    }
    /// Round-8: query-param secrets are scrubbed (the Slack-path find made
    /// this boundary load-bearing). Values after token/password/api_key/
    /// secret/sig/sas/sv become ***; foreign keys and non-URLs untouched.
    #[test]
    fn query_param_secrets_are_scrubbed() {
        assert_eq!(
            redact_secrets("GET https://h/hook?token=top-secret failed"),
            "GET https://h/hook?token=*** failed"
        );
        assert_eq!(
            redact_secrets("postgres://h/db?password=hunter2&sslmode=require"),
            "postgres://h/db?password=***&sslmode=require"
        );
        // `sv` deliberately NOT redacted since round-10 (service VERSION);
        // `sig` — the actual SAS credential — is.
        assert_eq!(
            redact_secrets("https://acc.blob/x?sv=2020&sig=abc%2F=="),
            "https://acc.blob/x?sv=2020&sig=***"
        );
        // Compound families (round-10): the dominant real-world shapes.
        for (input, want) in [
            ("?access_token=abc&x=1", "?access_token=***&x=1"),
            (
                "?X-Amz-Signature=deadbeef&X-Amz-Date=2026",
                "?X-Amz-Signature=***&X-Amz-Date=2026",
            ),
            ("&client_secret=s3cr3t ", "&client_secret=*** "),
            ("&sas_token=tok\"", "&sas_token=***\""),
            // reqwest's rendering: the paren must survive OUTSIDE the span.
            (
                "(https://h/hook?token=abc): connect error",
                "(https://h/hook?token=***): connect error",
            ),
            // Azure's service VERSION is diagnostic, not a secret.
            ("?sv=2020-08-04&sig=abc", "?sv=2020-08-04&sig=***"),
        ] {
            assert_eq!(redact_secrets(input), want, "{input}");
        }
        // A non-secret key and plain text stay byte-identical.
        assert_eq!(
            redact_secrets("https://h/x?page=2&limit=10"),
            "https://h/x?page=2&limit=10"
        );
        assert_eq!(redact_secrets("no urls here"), "no urls here");
    }

    use super::*;

    /// [`redact_secrets`] with no registered value, so the scan alone is exercised and no automaton is built per call.
    fn redact_plain(text: &str) -> String {
        redact_with(text, &[])
    }

    // ── URL-safety matrix: the recurring credential-leak class, at the infra
    //    level (docs/url-safety-matrix.yaml). The class has regressed THREE times
    //    (round-1 MSSQL round-trip, round-3 the state-URL redactor, and the general redactor
    //    here), each invisible to point tests. This data-driven test sweeps every
    //    scheme × hostile-userinfo shape through the general log redactor and
    //    asserts the secret NEVER survives. Adding a URL shape here is cheaper than
    //    another audit round; a redaction change that reopens the leak fails CI. ──
    #[test]
    fn redact_secrets_url_safety_matrix() {
        const SECRET: &str = "S3cr3tPw";
        // Every engine scheme rivet builds/logs.
        let schemes = ["postgresql", "mysql", "sqlserver", "mongodb", "oracle"];
        // Password bodies embedding the secret + a URL delimiter that has
        // historically defeated a redactor (a raw '/' is in the base64 alphabet;
        // '@'-before-'/' defeated round-3's fail-safe; ':' defeated the rfind split).
        let bodies = [
            SECRET.to_string(),
            format!("{SECRET}/x"),
            format!("{SECRET}?x"),
            format!("{SECRET}#x"),
            format!("{SECRET}@x"),
            format!("{SECRET}:x"),
            format!("pre/{SECRET}"),
            format!("a/b?c#{SECRET}"),
            format!("Kp@{SECRET}/x"), // '@' BEFORE '/' (round-4)
            format!("Kp@{SECRET}?x"),
            format!("Kp@{SECRET}#x"),
            format!("a:b:{SECRET}"), // ':'-bearing password (round-4)
        ];
        for scheme in schemes {
            for body in &bodies {
                // A plain URL, AND a URL with a stray '@' in the query after the host
                // (the RFC-legal ?opt=a@b shape — the round-4 stray-@ coverage gap).
                for url in [
                    format!("{scheme}://user:{body}@host:5432/db"),
                    format!("{scheme}://user:{body}@host:5432/db?opt=a@b"),
                ] {
                    // Bare, inside an error prefix, and mid-log-line (the three real
                    // shapes a URL reaches the sink in).
                    for ctx in [
                        url.clone(),
                        format!("connect to {url} failed: timeout"),
                        format!("[2026-07-22 ERROR src] dialing {url} then EOF"),
                    ] {
                        let out = redact_plain(&ctx);
                        assert!(
                            !out.contains(SECRET),
                            "SECRET leaked through redact_secrets\n  scheme={scheme} body={body}\n  in:  {ctx}\n  out: {out}"
                        );
                    }
                }
            }
        }
    }

    // ── redact_keyword_passwords (docs/url-safety-matrix.yaml) ─────────────

    /// Every keyword/value form and what it becomes, byte for byte.
    const KEYWORD_FORMS: [(&str, &str); 22] = [
        (
            "host=h port=5432 user=u password=S3cr3tPw dbname=d",
            "host=h port=5432 user=u password=*** dbname=d",
        ),
        (
            "host=h user=u password=S3cr3tPw",
            "host=h user=u password=***",
        ),
        (
            "host=h password = S3cr3tPw dbname=d",
            "host=h password = *** dbname=d",
        ),
        (
            r"host=h password='S3cr3tPw it\'s S3cr3tPw' dbname=d",
            "host=h password=*** dbname=d",
        ),
        (
            r"host=h password=S3cr3tPw\ S3cr3tPw dbname=d",
            "host=h password=*** dbname=d",
        ),
        (
            "host=h password=a;S3cr3tPw dbname=d",
            "host=h password=*** dbname=d",
        ),
        (
            "host=h password='S3cr3tPw never closed",
            "host=h password=***",
        ),
        (
            "Server=h,1433;Database=d;User Id=u;Password=S3cr3tPw;",
            "Server=h,1433;Database=d;User Id=u;Password=***;",
        ),
        (
            "Server=h;UID=u;PWD=S3cr3tPw;Encrypt=true",
            "Server=h;UID=u;PWD=***;Encrypt=true",
        ),
        (
            "Server=h;User Id=u;Password=two S3cr3tPw words;Encrypt=true",
            "Server=h;User Id=u;Password=***;Encrypt=true",
        ),
        (
            "Password=two S3cr3tPw words;Server=h",
            "Password=***;Server=h",
        ),
        (
            "Server=h;Password=S3cr3tPw trailing S3cr3tPw",
            "Server=h;Password=***",
        ),
        (
            "Server=h;Password=\"a;S3cr3tPw\"\"S3cr3tPw\";Encrypt=true",
            "Server=h;Password=***;Encrypt=true",
        ),
        (
            "Driver={x};Server=h;PWD={a;S3cr3tPw}}S3cr3tPw};Encrypt=yes",
            "Driver={x};Server=h;PWD=***;Encrypt=yes",
        ),
        (
            "sqlserver://h:1433;databaseName=app;user=sa;password=S3cr3tPw",
            "sqlserver://h:1433;databaseName=app;user=sa;password=***",
        ),
        (
            "sqlserver://h:1433;user=sa;password=p@S3cr3tPw;encrypt=true",
            "sqlserver://h:1433;user=sa;password=***;encrypt=true",
        ),
        ("PGPASSWORD=S3cr3tPw psql", "PGPASSWORD=*** psql"),
        (
            "spring.datasource.password=S3cr3tPw",
            "spring.datasource.password=***",
        ),
        (
            "MYSQL_PWD=S3cr3tPw x-passwd=S3cr3tPw",
            "MYSQL_PWD=*** x-passwd=***",
        ),
        (
            "host=a password=S3cr3tPw\nhost=b password=S3cr3tPw dbname=d",
            "host=a password=***\nhost=b password=*** dbname=d",
        ),
        (
            "nothing is listening on host=h port=1 password=S3cr3tPw dbname=d — check the port; then retry",
            "nothing is listening on host=h port=1 password=***; then retry",
        ),
        (
            "Server=h;Password=;Encrypt=true",
            "Server=h;Password=***;Encrypt=true",
        ),
    ];

    #[test]
    fn keyword_value_passwords_are_masked_in_every_form() {
        for (input, want) in KEYWORD_FORMS {
            assert_eq!(redact_keyword_passwords(input), want, "{input}");
            let through_all = redact_secrets(input);
            assert_eq!(through_all, want, "redact_secrets: {input}");
            assert_eq!(
                redact_secrets(&through_all),
                through_all,
                "a second pass must change nothing: {input}"
            );
            assert!(has_keyword_password(input), "{input}");
        }
    }

    /// Text main already handled, which the keyword/value pass must leave byte-identical.
    #[test]
    fn text_without_a_keyword_password_pair_is_untouched() {
        for s in [
            "host=h port=5432 user=u dbname=d sslmode=require",
            "Server=h;Database=d;Integrated Security=true;",
            "postgres://h/db?password=hunter2&sslmode=require",
            "postgresql://u@h/db?keep=1&db_password=x&tail=1",
            "the password is wrong",
            "passwords=3 password_env=PGPASS password: x",
            "mode=keyset chunk_size=1000",
            "naïve — host=h dbname=d",
        ] {
            assert_eq!(redact_keyword_passwords(s), s, "{s}");
            assert!(!has_keyword_password(s), "{s}");
        }
        assert_eq!(
            redact_secrets("postgres://h/db?password=hunter2&sslmode=require"),
            "postgres://h/db?password=***&sslmode=require",
            "a query pair still ends at `&`"
        );
        assert_eq!(
            redact_secrets("postgresql://u:pw@h:5432/db and host=h password=x dbname=d"),
            "postgresql://REDACTED@h:5432/db and host=h password=*** dbname=d"
        );
    }

    /// The secret never survives, whatever it is made of and wherever the string lands.
    #[test]
    fn redact_secrets_keyword_value_matrix() {
        const SECRET: &str = "S3cr3tPw";
        let bodies = [
            SECRET.to_string(),
            format!("{SECRET}@x"),
            format!("a@{SECRET}"),
            format!("{SECRET}/x?y#z"),
            format!("a=b&{SECRET}"),
            format!("a:{SECRET}:b"),
            format!("\"{SECRET}"),
            format!("a'{SECRET}"),
            format!("a{{{SECRET}"),
            format!("a,{SECRET})"),
        ];
        for body in &bodies {
            let quoted = body.replace('\'', r"\'");
            for conn in [
                format!("host=h port=5432 user=u password={body} dbname=d"),
                format!("host=h user=u dbname=d password={body}"),
                format!("host=h user=u password='{quoted} {quoted}' dbname=d"),
                format!("host=h user=u password={body};{body} dbname=d"),
                format!("Server=h,1433;Database=d;User Id=u;Password={body};"),
                format!("Server=h;UID=u;PWD={body} {body};Encrypt=true"),
                format!("pwd={body} {body};Server=h"),
                format!("sqlserver://h:1433;databaseName=app;user=sa;password={body}"),
                format!("sqlserver://h:1433;user=sa;PASSWORD = {body};encrypt=true"),
            ] {
                for ctx in [
                    conn.clone(),
                    format!("mssql url must start with sqlserver:// — got {conn}"),
                    format!("[2026-10-07 WARN src] dialing {conn}"),
                    format!("first line\nconnect to {conn}\nlast line"),
                ] {
                    let out = redact_plain(&ctx);
                    assert!(
                        !out.contains(SECRET),
                        "SECRET leaked\n  body={body}\n  in:  {ctx}\n  out: {out}"
                    );
                    assert!(out.contains("***"), "nothing was masked: {out}");
                    assert_eq!(redact_plain(&out), out, "second pass: {ctx}");
                }
            }
        }
    }

    /// The keyword/value scan of `input`; a string with no password pair must come back unchanged.
    fn keyword_scan(input: &str) -> Result<String, String> {
        let has = has_keyword_password(input);
        let out = redact_keyword_passwords(input);
        if has || out == input {
            Ok(out)
        } else {
            Err("masked a string with no password pair".to_string())
        }
    }

    /// `keyword_scan` of `input` on a hang-guarded thread.
    fn scan_within_budget(label: &str, input: &str) -> Result<String, String> {
        let owned = input.to_string();
        crate::test_budget::hang_guard(label, move || keyword_scan(&owned))
    }

    /// Unterminated quotes, a key at the very end, empty values, multi-byte text after `=`: each returns, and returns this.
    #[test]
    fn the_keyword_scan_returns_on_every_degenerate_shape() {
        for (input, want) in [
            ("password=", "password=***"),
            ("host=h password", "host=h password"),
            ("host=h password=", "host=h password=***"),
            ("host=h password= ", "host=h password= ***"),
            ("host=h password=\t\t", "host=h password=\t\t***"),
            ("password='never closed", "password=***"),
            ("password=\"never closed", "password=***"),
            ("pwd={never closed", "pwd=***"),
            ("password='", "password=***"),
            ("password=\\", "password=***"),
            ("password='\\", "password=***"),
            ("password=é", "password=***"),
            ("password=—x y", "password=*** y"),
            ("password=😀;x", "password=***"),
            ("naïve=x password=日本;", "naïve=x password=***"),
            ("=", "="),
            ("==", "=="),
            (" = ", " = "),
            (";=;", ";=;"),
            ("password==x", "password=***"),
            ("password=pwd =y", "password=*** =y"),
            (
                "host=h password='a b'pwd=S3cr3tPw",
                "host=h password=***pwd=***",
            ),
            (
                "host=h password=a;pwd=S3cr3tPw dbname=d",
                "host=h password=*** dbname=d",
            ),
            (
                "host=h password=S3cr3tPw\\\nnext line",
                "host=h password=***\nnext line",
            ),
            (
                "host=h password=S3cr3tPw\\\r\nnext line",
                "host=h password=***\r\nnext line",
            ),
            ("password=x\r\npassword=y", "password=***\r\npassword=***"),
            ("x;password= ;y", "x;password= ***;y"),
            ("password=***", "password=***"),
            ("password=***x y", "password=*** y"),
            (
                "Server=h;Pwd=S3cr3tPw\\;tail;x=1",
                "Server=h;Pwd=***;tail;x=1",
            ),
            ("a ?password=x", "a ?password=x"),
            ("a &pwd = x y", "a &pwd = x y"),
        ] {
            assert_eq!(
                scan_within_budget(input, input).as_deref(),
                Ok(want),
                "{input:?}"
            );
        }
    }

    /// A hostile shape: its label, the input and the output the scan must give.
    type Shape = (&'static str, (String, String));

    /// The hostile shapes of keyword text, about `mb` bytes each, with the output the scan must give.
    fn keyword_shapes(mb: usize) -> Vec<(&'static str, String, String)> {
        let blanks = " ".repeat(mb);
        vec![
            ("`;=` repeated", ";=".repeat(mb / 2), ";=".repeat(mb / 2)),
            ("`=` alone", "=".repeat(mb), "=".repeat(mb)),
            (
                "`pwd=a ` repeated, no `;`",
                "pwd=a ".repeat(mb / 6),
                "pwd=*** ".repeat(mb / 6),
            ),
            (
                "`pwd=é ` repeated",
                "pwd=é ".repeat(mb / 7),
                "pwd=*** ".repeat(mb / 7),
            ),
            (
                "masked pairs repeated",
                "pwd=*** ".repeat(mb / 8),
                "pwd=*** ".repeat(mb / 8),
            ),
            (
                "blanks around every `=`",
                "pwd \t= \t".repeat(mb / 8),
                "pwd \t= \t*** \t= \t".repeat(mb / 16),
            ),
            (
                "`pwd=;` repeated",
                "pwd=;".repeat(mb / 5),
                "pwd=***".to_string(),
            ),
            (
                "`pwd=` then `;x=y` repeated",
                format!("a;pwd={}", ";x=y".repeat(mb / 4)),
                format!("a;pwd=***{}", ";x=y".repeat(mb / 4)),
            ),
            (
                "`password=` repeated",
                "password=".repeat(mb / 9),
                "password=***".to_string(),
            ),
            (
                "a quote that never closes",
                format!("pwd='{}", "a=b;".repeat(mb / 4)),
                "pwd=***".to_string(),
            ),
            (
                "an opening quote in every pair",
                "pwd='a".repeat(mb / 6),
                "pwd=***".to_string(),
            ),
            (
                "a megabyte of blanks before `=`",
                format!("pwd{blanks}=x"),
                format!("pwd{blanks}=***"),
            ),
            (
                "a megabyte keyword",
                format!("{}=x", "a".repeat(mb)),
                format!("{}=x", "a".repeat(mb)),
            ),
        ]
    }

    /// Eight times the hostile text costs about eight times the CPU, and every shape gets the exact output.
    #[test]
    fn the_keyword_scan_is_linear_on_a_hostile_megabyte() {
        use crate::test_budget::{SCALE, SMALL, linear_cost};
        for ((label, small, want_small), (_, large, want_large)) in keyword_shapes(SMALL)
            .into_iter()
            .zip(keyword_shapes(SMALL * SCALE))
        {
            let (got_small, got_large) =
                linear_cost(label, small, large, |input: &String| keyword_scan(input));
            assert_eq!(got_small, Ok(want_small), "{label}: small");
            assert_eq!(got_large, Ok(want_large), "{label}: large");
        }
    }

    // ── redact_url_passwords ───────────────────────────────────────────────

    #[test]
    fn rewrites_postgres_userinfo_with_password() {
        let s = "connection failed to postgresql://alice:s3cret@db.prod:5432/orders: timeout";
        let out = redact_url_passwords(s);
        assert!(!out.contains("s3cret"), "password must be stripped: {out}");
        assert!(
            out.contains("postgresql://REDACTED@db.prod:5432/orders"),
            "expected REDACTED@host, got: {out}",
        );
    }

    #[test]
    fn rewrites_mysql_userinfo_with_password() {
        let s = "auth error: mysql://root:hunter2@10.0.0.5:3306/billing";
        let out = redact_url_passwords(s);
        assert!(!out.contains("hunter2"));
        assert!(out.contains("mysql://REDACTED@10.0.0.5"));
    }

    #[test]
    fn preserves_bare_user_at_host_without_password() {
        // `user@host` has no password to strip; rewriting it would lose
        // useful triage signal.  Pin the conservative behaviour.
        let s = "connection: postgresql://alice@db.prod:5432/orders";
        assert_eq!(redact_url_passwords(s), s);
    }

    #[test]
    fn idempotent_on_already_redacted_string() {
        let s = "postgresql://REDACTED@db.prod:5432/orders";
        assert_eq!(redact_url_passwords(s), s);
    }

    #[test]
    fn preserves_non_url_text_with_at_sign() {
        // `email@example.com` is not a URL — must not be rewritten.
        let s = "user alice@example.com reported failure";
        assert_eq!(redact_url_passwords(s), s);
    }

    #[test]
    fn handles_multiple_urls_in_one_string() {
        let s = "primary postgresql://a:b@h1/d failed, retrying mysql://c:d@h2/d";
        let out = redact_url_passwords(s);
        assert!(!out.contains("a:b@"));
        assert!(!out.contains("c:d@"));
        assert!(out.contains("postgresql://REDACTED@h1/d"));
        assert!(out.contains("mysql://REDACTED@h2/d"));
    }

    #[test]
    fn stops_at_whitespace_in_userinfo() {
        // Userinfo cannot contain whitespace — defensive guard against
        // matching wild `://foo bar@…` substrings inside prose.
        let s = "scheme://broken token@host";
        assert_eq!(redact_url_passwords(s), s);
    }

    #[test]
    fn preserves_strings_without_urls() {
        let s = "export 'orders' failed: relation does not exist";
        assert_eq!(redact_url_passwords(s), s);
    }

    /// `unit` repeated to about `mb` bytes, as the input and as the output a scan must leave untouched.
    fn same(unit: &str, mb: usize) -> (String, String) {
        (unit.repeat(mb / unit.len()), unit.repeat(mb / unit.len()))
    }

    /// The hostile shapes of query text, about `mb` bytes each, as `(label, (input, wanted output))`.
    fn query_shapes(mb: usize) -> Vec<Shape> {
        let same = |unit: &str| same(unit, mb);
        vec![
            ("`?` alone", same("?")),
            ("`&a` repeated, no `=`", same("&a")),
            ("`&a=1` repeated, no secret", same("&a=1")),
            (
                "a megabyte key",
                (
                    format!("?{}=1", "a".repeat(mb)),
                    format!("?{}=1", "a".repeat(mb)),
                ),
            ),
            (
                "a megabyte secret key",
                (
                    format!("?{}_token=x", "a".repeat(mb)),
                    format!("?{}_token=***", "a".repeat(mb)),
                ),
            ),
            (
                "a megabyte secret",
                (
                    format!("?token={}", "x".repeat(mb)),
                    "?token=***".to_string(),
                ),
            ),
            (
                "`?token=x&` repeated",
                ("?token=x&".repeat(mb / 9), "?token=***&".repeat(mb / 9)),
            ),
        ]
    }

    /// The hostile shapes of URL text, about `mb` bytes each, as `(label, (input, wanted output))`.
    fn url_shapes(mb: usize) -> Vec<Shape> {
        let same = |unit: &str| same(unit, mb);
        vec![
            ("letters alone", same("a")),
            ("scheme characters alone", same("a1+.-")),
            ("`a://` repeated", same("a://")),
            ("`://` repeated", same("://")),
            ("`@` alone", same("@")),
            (
                "`a://b@` repeated, the next `://` its colon",
                ("a://b@".repeat(mb / 6), "a://REDACTED@".to_string()),
            ),
            ("`a://b@ ` repeated, no password", same("a://b@ ")),
            ("`1://b:c@` repeated, no scheme letter", same("1://b:c@")),
            ("multi-byte text", same("é—")),
            (
                "`a://` repeated before one userinfo",
                (
                    format!("{}u:p@h", "a://".repeat(mb / 4)),
                    "a://REDACTED@h".to_string(),
                ),
            ),
            (
                "one URL per word",
                (
                    "a://u:p@h ".repeat(mb / 10),
                    "a://REDACTED@h ".repeat(mb / 10),
                ),
            ),
            (
                "one URL, a megabyte password",
                (
                    format!("a://u:{}@h", "p@:/".repeat(mb / 4)),
                    "a://REDACTED@h".to_string(),
                ),
            ),
        ]
    }

    /// Each shape at `SMALL` and eight times that costs about eight times the CPU through `scan`, and gives the exact output.
    fn assert_scan_linear(shapes: fn(usize) -> Vec<Shape>, scan: fn(&str) -> String) {
        use crate::test_budget::{SCALE, SMALL, linear_cost};
        for ((label, (small, want_small)), (_, (large, want_large))) in
            shapes(SMALL).into_iter().zip(shapes(SMALL * SCALE))
        {
            let (got_small, got_large) =
                linear_cost(label, small, large, move |input: &String| scan(input));
            assert!(
                got_small == want_small,
                "{label}: small: {} bytes out",
                got_small.len()
            );
            assert!(
                got_large == want_large,
                "{label}: large: {} bytes out",
                got_large.len()
            );
        }
    }

    /// Hostile query text is scanned in one pass: the exact output at a CPU cost that grows with the input.
    #[test]
    fn the_query_scan_is_linear_on_a_hostile_megabyte() {
        assert_scan_linear(query_shapes, redact_query_secrets);
    }

    /// Hostile URL text is scanned in one pass: the exact output at a CPU cost that grows with the input.
    #[test]
    fn the_url_scan_is_linear_on_a_hostile_megabyte() {
        assert_scan_linear(url_shapes, redact_url_passwords);
    }

    /// The scan as specified before it became one pass: at each byte a scheme, `://`, then the last `@` before whitespace with a `:` ahead of it.
    fn reference_url_scan(s: &str) -> String {
        let bytes = s.as_bytes();
        let is_scheme = |b: &u8| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'.' | b'-');
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            let scheme_end = i + 1 + bytes[i + 1..].iter().take_while(|b| is_scheme(b)).count();
            let userinfo = scheme_end + 3;
            let word_end = bytes[i..]
                .iter()
                .position(u8::is_ascii_whitespace)
                .map_or(bytes.len(), |n| i + n);
            let at = (userinfo..word_end).rev().find(|k| bytes[*k] == b'@');
            match at {
                Some(at)
                    if bytes[i].is_ascii_alphabetic()
                        && bytes[scheme_end..].starts_with(b"://")
                        && bytes[userinfo..at].contains(&b':') =>
                {
                    out.extend_from_slice(&bytes[i..userinfo]);
                    out.extend_from_slice(b"REDACTED");
                    i = at;
                }
                _ => {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
        }
        String::from_utf8(out).expect("whole characters are copied or replaced by ASCII")
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 4096, ..Default::default()
        })]

        /// Any text built from URL punctuation, whitespace and multi-byte characters is rewritten exactly as the byte-at-a-time scan rewrote it, and a second pass changes nothing.
        #[test]
        fn the_url_scan_matches_its_reference_on_any_text(text in "[ab1+.:/@?# \t\né—]{0,48}") {
            let once = redact_url_passwords(&text);
            proptest::prop_assert_eq!(&once, &reference_url_scan(&text), "{:?}", text);
            proptest::prop_assert_eq!(&redact_url_passwords(&once), &once, "{:?}", text);
        }

        /// A query key of percent escapes (any bytes, so any decoded text) followed by a keyword is read without a panic, and masked exactly when the keyword names a password.
        #[test]
        fn a_percent_escaped_prefix_before_a_keyword_is_read_without_a_panic(
            prefix in "(%[0-9A-Fa-f]{2}){1,3}",
            keyword in proptest::sample::select(vec!["password", "passwd", "PWD", "n", "pass"]),
        ) {
            let text = format!("?{prefix}{keyword}=x");
            let want = if keyword == "n" || keyword == "pass" { text.clone() } else { format!("?{prefix}{keyword}=***") };
            proptest::prop_assert_eq!(redact_plain(&text), want);
        }

        /// Arbitrary UTF-8 passes every redactor without a panic, and unchanged when it holds neither an `@` nor an `=`.
        #[test]
        fn any_utf8_text_is_redacted_without_a_panic(text in "\\PC{0,64}") {
            let out = redact_plain(&text);
            proptest::prop_assert!(text.contains(['@', '=']) || out == text, "{:?} -> {:?}", text, out);
        }
    }

    /// A percent-encoded query key that decodes to a multi-byte character is read without a panic.
    #[test]
    fn a_query_key_decoding_to_a_multibyte_character_is_read_without_a_panic() {
        for text in ["?%FFn=x", "a?b=1&%E2%82%ACn=2", "?%D0%BF=1", "&%E6%97%A5=v"] {
            assert_eq!(redact_secrets(text), text);
        }
        assert_eq!(redact_secrets("?%FFpwd=x"), format!("?%FFpwd={MASK}"));
    }

    /// A text that ends inside a URL, a query key or a multi-byte character is returned whole.
    #[test]
    fn text_that_ends_mid_shape_is_untouched() {
        for text in [
            "why?",
            "a&b",
            "x?token",
            "x?token=",
            "a",
            "a:",
            "a://",
            "a://b",
            "a://b:c",
            "a://@",
            "é",
            "a://b:é",
            "ошибка —", // allow-cyrillic
        ] {
            let want = if text == "x?token=" {
                "x?token=***"
            } else {
                text
            };
            assert_eq!(redact_secrets(text), want, "{text:?}");
        }
    }

    /// A scheme may hold digits and `+ . -` after its first letter, and a secret query key may be of any length.
    #[test]
    fn a_compound_scheme_and_a_long_secret_key_are_redacted() {
        for (text, want) in [
            (
                "postgresql+psycopg2://u:S3cr3tPw@h/d",
                "postgresql+psycopg2://REDACTED@h/d",
            ),
            ("s3://key:S3cr3tPw@bucket", "s3://REDACTED@bucket"),
            ("x.y-z1://u:S3cr3tPw@h", "x.y-z1://REDACTED@h"),
            ("1a://u:S3cr3tPw@h", "1a://REDACTED@h"),
            ("12://u:S3cr3tPw@h", "12://u:S3cr3tPw@h"),
        ] {
            assert_eq!(redact_url_passwords(text), want, "{text:?}");
        }
        let key = format!("{}_token", "k".repeat(80));
        assert_eq!(
            redact_query_secrets(&format!("?{key}=S3cr3tPw&x=1")),
            format!("?{key}=***&x=1")
        );
    }

    const PASSWORD_KEYS: [&str; 12] = [
        "password",
        "PASSWORD",
        "sslpassword",
        "SSLPassword",
        "ssl_password",
        "db.password",
        "x-passwd",
        "passwd",
        "pwd",
        "Pwd",
        "MYSQL_PWD",
        "svc.admin.pwd",
    ];

    /// The URL query path masks the value of every key the keyword path calls a password, in any case.
    #[test]
    fn a_query_pair_whose_key_names_a_password_is_masked_in_any_case() {
        assert_eq!(
            redact_secrets(
                "postgres://u:p@h:5432/db?sslmode=require&sslpassword=TOPSECRET&SSLPassword=OTHER"
            ),
            "postgres://REDACTED@h:5432/db?sslmode=require&sslpassword=***&SSLPassword=***"
        );
        for key in PASSWORD_KEYS {
            for lead in ['?', '&'] {
                let text = format!("postgres://h/db{lead}a=1&{key}=S3cr3tPw&b=2");
                let want = format!("postgres://h/db{lead}a=1&{key}=***&b=2");
                assert_eq!(redact_secrets(&text), want, "{text:?}");
                assert_eq!(redact_query_secrets(&text), want, "{text:?}");
            }
        }
    }

    /// A query key spelled with percent escapes is read decoded: `pass%77ord` is `password`; a key that decodes to a non-secret stays.
    #[test]
    fn a_percent_encoded_query_key_that_names_a_password_is_masked() {
        for (text, want) in [
            (
                "postgres://h/db?pass%77ord=S3cr3tPw&b=2",
                "postgres://h/db?pass%77ord=***&b=2",
            ),
            (
                "postgres://h/db?a=1&%70wd=S3cr3tPw",
                "postgres://h/db?a=1&%70wd=***",
            ),
            (
                "postgres://h/db?ssl%50assword=S3cr3tPw",
                "postgres://h/db?ssl%50assword=***",
            ),
            (
                "postgres://h/db?options=-csearch_path%3Dp&application_name=x%20y",
                "postgres://h/db?options=-csearch_path%3Dp&application_name=x%20y",
            ),
        ] {
            assert_eq!(redact_secrets(text), want, "{text:?}");
        }
    }

    /// A query key whose percent escapes decode to non-ASCII text is read without a panic, and a password keyword after it is masked.
    #[test]
    fn a_query_key_decoding_to_non_ascii_text_is_read_without_a_panic() {
        for (text, want) in [
            ("?%FFn=x", "?%FFn=x"),
            ("&%C3%A9=x", "&%C3%A9=x"),
            ("?%E2%82%ACpwd=x", "?%E2%82%ACpwd=***"),
            ("?%C3%B1password=x", "?%C3%B1password=***"),
            ("?%FFpasswd=x", "?%FFpasswd=***"),
            ("?%FFa=x", "?%FFa=x"),
            ("?\u{FFFD}n=x", "?\u{FFFD}n=x"),
            ("\u{FFFD}n=x", "\u{FFFD}n=x"),
            ("\u{20AC}pwd=x", "\u{20AC}pwd=***"),
        ] {
            assert_eq!(redact_secrets(text), want, "{text:?}");
        }
    }

    /// One rule governs both paths: a key the keyword path masks is masked in a URL query, and a key it ignores stays.
    #[test]
    fn the_keyword_path_and_the_query_path_agree_on_which_keys_are_passwords() {
        for key in PASSWORD_KEYS {
            let keyword = redact_keyword_passwords(&format!("host=h {key}=S3cr3tPw dbname=d"));
            assert!(
                !keyword.contains("S3cr3tPw"),
                "keyword path leaked for {key}"
            );
            let query = redact_secrets(&format!("mysql://h/d?{key}=S3cr3tPw"));
            assert!(!query.contains("S3cr3tPw"), "query path leaked for {key}");
        }
        for key in [
            "sslmode",
            "passwordless",
            "pass",
            "application_name",
            "pwd2",
        ] {
            let keyword = format!("host=h {key}=visible dbname=d");
            assert_eq!(redact_keyword_passwords(&keyword), keyword, "{key}");
            let query = format!("mysql://h/d?{key}=visible");
            assert_eq!(redact_secrets(&query), query, "{key}");
        }
    }

    /// Query pairs that name no secret keep their text byte for byte.
    #[test]
    fn query_pairs_that_name_no_secret_are_left_intact() {
        for text in [
            "postgres://h/db?sslmode=require&application_name=svc&connect_timeout=10",
            "postgres://h/db?sslrootcert=/etc/ca.pem&sslcert=/etc/c.pem&sslkey=/etc/k.pem",
            "postgres://h/db?passwordless=1&user.name=bob&a.b.c=1",
            "https://acc.blob/x?sv=2020-08-04&se=2030&sp=r",
            "postgres://h/db?mypass=visible&keypwdx=visible",
        ] {
            assert_eq!(redact_secrets(text), text, "{text:?}");
        }
    }

    // ── redact_error ───────────────────────────────────────────────────────

    #[test]
    fn redact_error_strips_password_from_anyhow_chain() {
        let e = anyhow::anyhow!("connect failed to postgresql://alice:s3cret@db.prod/orders");
        let out = redact_error(&e);
        assert!(!out.contains("s3cret"));
        assert!(out.contains("REDACTED@db.prod"));
    }

    // ── F-NEW-C: multi-byte UTF-8 must round-trip ─────────────────────────────

    #[test]
    fn preserves_em_dash_and_other_multibyte_glyphs() {
        // Before the F-NEW-C fix, the byte-by-byte loop in
        // `redact_url_passwords` double-encoded every non-ASCII codepoint:
        // the em-dash `—` (UTF-8 e2 80 94) came out as `â\u{80}\u{94}`
        // (c3 a2 c2 80 c2 94).  This test pins the round-trip so the
        // regression cannot return silently in any error message.
        let s = "export 'orders': --resume refused — destination prefix has _SUCCESS";
        assert_eq!(
            redact_url_passwords(s),
            s,
            "non-URL text containing an em-dash must pass through unchanged"
        );

        let s2 = "сообщение об ошибке: cannot connect";
        assert_eq!(
            redact_url_passwords(s2),
            s2,
            "Cyrillic text must pass through unchanged"
        );

        // And it must still redact correctly when the string contains
        // BOTH multi-byte glyphs and a redactable URL.
        let s3 = "ошибка — postgresql://u:p@host/db: dropped";
        let out = redact_url_passwords(s3);
        assert!(out.contains("ошибка — postgresql://REDACTED@host/db"));
        assert!(!out.contains("u:p@"));
    }

    // ── SEC-RED: embedded `@` in password must not leak ───────────────────────

    #[test]
    fn sec_redact_url_password_with_at() {
        // SEC-RED V8: redact_url_passwords splits userinfo at the FIRST `@`,
        // leaking the password tail after an embedded `@`. The userinfo walk in
        // the scan breaks on the first `@` it sees, so the password
        // `p@ssw0rd` is split: only `p` is treated as the password and the
        // tail `ssw0rd` survives in the output. The userinfo terminator must be
        // the LAST `@` before the path/query (rfind semantics).
        let s = "connect failed to postgresql://rivet:p@ssw0rd@db.example.com:5432/orders";
        let out = redact_url_passwords(s);
        // No fragment of the password may survive. `ssw0rd` is the tail that
        // leaks today.
        assert!(
            !out.contains("ssw0rd"),
            "password tail after embedded @ must not leak: {out}"
        );
        assert!(
            !out.contains("p@ssw0rd"),
            "full password must not leak: {out}"
        );
        // Host and path must be retained, redacted to REDACTED@host.
        assert!(
            out.contains("postgresql://REDACTED@db.example.com:5432/orders"),
            "expected REDACTED@host with embedded-@ password stripped, got: {out}"
        );

        // Guard: a normal password (no embedded @) still redacts correctly so
        // this test pins the fix rather than just any change.
        let normal = "connect failed to postgresql://rivet:s3cret@db.example.com:5432/orders";
        let normal_out = redact_url_passwords(normal);
        assert!(
            !normal_out.contains("s3cret"),
            "normal password must still be redacted: {normal_out}"
        );
        assert!(
            normal_out.contains("postgresql://REDACTED@db.example.com:5432/orders"),
            "normal password redaction unchanged: {normal_out}"
        );
    }

    /// A value of exactly the minimum length is masked, raw and percent-encoded; one byte shorter is not.
    #[test]
    fn a_value_at_the_minimum_length_is_masked_and_a_shorter_one_is_not() {
        super::mask_value_in_output("Qz8#mW2v");
        super::mask_value_in_output("Kp4!xR7");
        assert_eq!(
            redact_secrets("a Qz8#mW2v b Qz8%23mW2v c"),
            format!("a {MASK} b {MASK} c")
        );
        assert_eq!(redact_secrets("a Kp4!xR7 b"), "a Kp4!xR7 b");
    }

    /// A registered value that is a prefix of another registered value never leaves the longer one's tail in the text, whichever registered first.
    #[test]
    fn a_registered_prefix_does_not_leave_the_tail_of_a_longer_registered_value() {
        for (short, long) in [
            (
                "V1146aaaaPREFIX",
                "V1146aaaaPREFIX-and-LATER-TAIL-SECRET-99",
            ),
            (
                "V1146bbbbPREFIX",
                "V1146bbbbPREFIX-and-FIRST-TAIL-SECRET-99",
            ),
        ] {
            if short.contains("bbbb") {
                super::mask_value_in_output(long);
                super::mask_value_in_output(short);
            } else {
                super::mask_value_in_output(short);
                super::mask_value_in_output(long);
            }
            let shown = redact_secrets(&format!("echoed {long} end"));
            assert_eq!(shown, format!("echoed {MASK} end"), "{shown}");
        }
    }
    /// The forms the registry would hold for each value, in the given order.
    fn known(values: &[&str]) -> Vec<String> {
        values.iter().flat_map(|v| registered_forms(v)).collect()
    }

    /// A registered value that is a scheme, a password keyword or a query family does not hide the credential a scanner reads after it, whichever order the values registered in.
    #[test]
    fn a_registered_scanner_anchor_does_not_leave_another_credential_in_clear() {
        let rows = [
            (
                "postgres",
                "connect postgres://rivet:StatePw1146x@db.internal:5432/state failed",
                "connect ***://REDACTED@db.internal:5432/state failed",
            ),
            (
                "postgresql",
                "connect postgresql://rivet:StatePw1146x@db.internal:5432/state failed",
                "connect ***://REDACTED@db.internal:5432/state failed",
            ),
            (
                "sqlserver",
                "connect sqlserver://rivet:StatePw1146x@db.internal:1433/state failed",
                "connect ***://REDACTED@db.internal:1433/state failed",
            ),
            (
                "signature",
                "GET /x?x=1&signature=OtherSig1146 failed",
                "GET /x?x=1&***=*** failed",
            ),
            (
                "db.password",
                "db.password=OtherKw1146 user=u",
                "***=*** user=u",
            ),
            (
                "x-api-key",
                "GET /x?x-api-key=OtherKey1146 failed",
                "GET /x?***=*** failed",
            ),
        ];
        for (anchor, text, want) in rows {
            for values in [[anchor, "StatePw1146x"], ["StatePw1146x", anchor]] {
                let shown = redact_with(text, &known(&values));
                assert_eq!(shown, want, "anchor {anchor}, order {values:?}");
            }
            assert_eq!(
                redact_with(text, &known(&[anchor])),
                want,
                "anchor {anchor}"
            );
        }
    }

    /// A value equal to a scanner anchor is still masked wherever it is not the anchor.
    #[test]
    fn a_registered_scanner_anchor_is_masked_where_it_is_not_an_anchor() {
        let known = known(&["postgres", "signature", "db.password"]);
        assert_eq!(
            redact_with(
                "user postgres; password=postgres; signature in db.password",
                &known
            ),
            "user ***; password=***; *** in ***"
        );
        assert_eq!(
            redact_with("postgres://postgres:pw1146xyz@h/d", &known),
            "***://REDACTED@h/d"
        );
    }

    /// Overlapping registered values are masked as one run, whichever registered first; adjacent ones keep one mask each.
    #[test]
    fn overlapping_registered_values_leave_no_tail() {
        let text = "echo XOVaaaa-1234-bbbbYOV end";
        for values in [
            ["XOVaaaa-1234", "1234-bbbbYOV"],
            ["1234-bbbbYOV", "XOVaaaa-1234"],
        ] {
            assert_eq!(
                redact_with(text, &known(&values)),
                "echo *** end",
                "{values:?}"
            );
        }
        assert_eq!(redact_with("aaaaaaaaaaaa", &known(&["aaaaaaaa"])), "***");
        assert_eq!(
            redact_with(
                "XOVaaaa-1234bbbbYOV2",
                &known(&["XOVaaaa-1234", "bbbbYOV2"])
            ),
            "******"
        );
    }

    /// A value is masked raw and percent-encoded in upper-case and in lower-case hex; a short value and the word password are not registered.
    #[test]
    fn a_registered_value_is_masked_in_both_hex_cases() {
        let known = known(&["Xy:Zq?Wv9"]);
        let text = "a Xy:Zq?Wv9 b Xy%3AZq%3FWv9 c Xy%3aZq%3fWv9 d";
        assert_eq!(redact_with(text, &known), "a *** b *** c *** d");
        assert!(registered_forms("Kp4!xR7").is_empty());
        for word in ["password", "PASSWORD", "Password"] {
            assert!(registered_forms(word).is_empty(), "{word}");
        }
    }

    /// A megabyte of one repeated registered value is masked in one pass.
    #[test]
    fn a_hostile_megabyte_of_overlapping_occurrences_is_masked_in_one_pass() {
        let text = "a".repeat(1 << 20);
        assert_eq!(
            known_spans(&text, &automaton(&known(&["aaaaaaaa"])).unwrap().unwrap()),
            vec![(0, 1 << 20)]
        );
    }

    /// A registered keyword that is not followed by `=` is no anchor and is masked.
    #[test]
    fn a_registered_keyword_not_followed_by_an_equals_sign_is_masked() {
        let known = known(&["db.password", "x-signature"]);
        assert_eq!(
            redact_with("use db.password here, x-signature too", &known),
            format!("use {MASK} here, {MASK} too")
        );
        assert_eq!(
            redact_with("db.password:x-signature", &known),
            format!("{MASK}:{MASK}")
        );
    }

    /// A registered key, spelled percent-encoded in either hex case, still lets the query scanner mask the credential after it.
    #[test]
    fn a_registered_query_key_in_any_spelling_does_not_leave_another_credential_in_clear() {
        let rows = [
            (
                "x-api-key",
                "GET /x?x%2Dapi%2Dkey=OtherKey1146 failed",
                "GET /x?***=*** failed",
            ),
            (
                "x-api-key",
                "GET /x?x%2dapi%2dkey=OtherKey1146 failed",
                "GET /x?***=*** failed",
            ),
            (
                "my_token",
                "GET /x?my%5Ftoken=OtherTok1146 failed",
                "GET /x?***=*** failed",
            ),
            (
                "signature",
                "GET /x?a=1&x%2Dsignature=OtherSig1146 failed",
                "GET /x?a=1&x%2D***=*** failed",
            ),
            (
                "client_secret",
                "GET /x?client%5Fsecret=OtherSec1146 failed",
                "GET /x?***=*** failed",
            ),
        ];
        for (anchor, text, want) in rows {
            for values in [[anchor, "StatePw1146x"], ["StatePw1146x", anchor]] {
                assert_eq!(redact_with(text, &known(&values)), want, "{anchor} {text}");
            }
        }
    }

    /// A registered value that straddles a scanner anchor and the text around it leaves no other credential in clear.
    #[test]
    fn a_registered_value_straddling_an_anchor_leaves_no_other_credential_in_clear() {
        assert_eq!(
            redact_with(
                "connect postgres://rivet:OtherPw1146@db/x",
                &known(&["stgres:/"])
            ),
            "connect po***/REDACTED@db/x"
        );
        assert_eq!(
            redact_with("password=OtherKw1146", &known(&["ssword=O"])),
            "pa***"
        );
    }

    /// A registered value that is no anchor of any scanner is masked, the text around it kept.
    #[test]
    fn a_registered_value_no_scanner_reads_is_masked() {
        let rows = [
            (
                "Tr0ub4dor-sig",
                "echo Tr0ub4dor-sig=1 done",
                "echo ***=1 done",
            ),
            ("Tr0ub4dor9", "bad url Tr0ub4dor9://x", "bad url ***://x"),
            ("Tr0 ub4dor9", "bad Tr0 ub4dor9://x", "bad ***://x"),
            ("MyAppPwd", "MyAppPwd=1", "***=***"),
        ];
        for (value, text, want) in rows {
            assert_eq!(redact_with(text, &known(&[value])), want, "{text}");
        }
    }

    /// A registered password that stands in its own pair, in each grammar, is masked as the plain replace followed by the scanners masked it before the anchors were left to the scanners.
    #[test]
    fn a_registered_password_in_its_own_pair_is_masked_as_a_plain_replace_would() {
        let password = "hunter2 hunter2";
        let rows = [
            "host=db password=hunter2 hunter2 port=1",
            "Server=h;Password=hunter2 hunter2;Db=x",
            "Server=h; Password = hunter2 hunter2;Db=x",
            "password='hunter2 hunter2' x",
            "password=\"hunter2 hunter2\" x",
            "password={hunter2 hunter2} x",
            "GET /x?a=1&password=hunter2 hunter2 end",
            "postgres://rivet:hunter2%20hunter2@db/x",
        ];
        for text in rows {
            let plain = text.replace(password, MASK);
            let want =
                redact_query_secrets(&redact_url_passwords(&redact_keyword_passwords(&plain)));
            assert_eq!(redact_with(text, &known(&[password])), want, "{text}");
        }
    }

    /// A registered value that holds a tab and `***` hides the userinfo the scanners hid when it was a plain mask.
    #[test]
    fn a_registered_value_holding_a_tab_does_not_expose_what_a_plain_mask_hid() {
        let text = "?\tQZ;*******mysql://Password=?\tQZ;***db.password ;user:K@h?\tQZ;***";
        assert_eq!(
            redact_with(text, &known(&["?\tQZ;***"])),
            "*******mysql://***@h***"
        );
    }

    /// A registered value equal to the word the URL scanner prints is masked there too.
    #[test]
    fn a_registered_redacted_is_masked_where_the_url_scanner_prints_it() {
        assert_eq!(
            redact_with("pg://u:pw@h REDACTED", &known(&["REDACTED"])),
            "pg://***@h ***"
        );
    }

    /// A value the original text does not hold is not looked for in what the scanners print.
    #[test]
    fn a_value_the_text_does_not_hold_is_not_looked_for_in_the_scanners_output() {
        for (value, text, want) in [
            ("pwd=***&QZ", "x ?pwd=K9&QZ y", "x ?pwd=***&QZ y"),
            (
                "REDACTED@hostQZ",
                "pg://u:K9@hostQZ",
                "pg://REDACTED@hostQZ",
            ),
        ] {
            assert_eq!(redact_with(text, &known(&[value])), want, "{text}");
            assert_eq!(redact_by(text, None), want, "{text}");
        }
    }

    /// A value is masked in the encodings rivet itself writes: the URL userinfo set and form encoding, in both hex cases.
    #[test]
    fn a_registered_value_is_masked_in_its_userinfo_and_form_encodings() {
        let known = known(&["my secret~pw!"]);
        let text = "a my secret~pw! b my%20secret~pw%21 c my+secret%7Epw%21 d my%20secret%7Epw%21 e my%20secret~pw%21 f";
        assert_eq!(redact_with(text, &known), "a *** b *** c *** d *** e *** f");
        let lower = "a my%20secret%7epw%21 b my+secret%7epw%21 c";
        assert_eq!(redact_with(lower, &known), "a *** b *** c");
    }

    /// Spans merge only where they overlap, and a scanner edit swallows a span it cuts and leaves the other spans masked where they stand.
    #[test]
    fn spans_merge_where_they_overlap_and_an_edit_cuts_what_it_covers() {
        assert_eq!(
            merged(vec![(5, 9), (0, 4), (4, 6), (20, 30), (22, 25)]),
            [(0, 4), (4, 9), (20, 30)]
        );
        let text = "abcdefgh password=ijklmnop qrstuvwx";
        assert_eq!(
            scan_around(text, &[(0, 8), (18, 22), (27, 35)]),
            "*** password=*** ***"
        );
        assert_eq!(
            scan_around(text, &[(0, 8), (27, 35)]),
            "*** password=*** ***"
        );
    }

    /// A registered value nested inside another is masked as the longer one, tail included.
    #[test]
    fn a_registered_value_nested_in_a_longer_one_leaves_no_tail() {
        let long = "abcdefghijklmnop";
        for values in [[long, "cdefghij"], ["cdefghij", long]] {
            assert_eq!(
                redact_with("xx abcdefghijklmnop yy", &known(&values)),
                "xx *** yy",
                "{values:?}"
            );
        }
    }

    /// Every two-letter word of 1 to `max` letters.
    fn two_letter_words(max: usize) -> Vec<String> {
        let mut words = vec![String::new()];
        let mut all = Vec::new();
        for _ in 0..max {
            words = words
                .iter()
                .flat_map(|w| [format!("{w}a"), format!("{w}b")])
                .collect();
            all.extend(words.iter().cloned());
        }
        all
    }

    /// The spans of every occurrence of every value in `text`, found by trying each offset, with overlapping spans joined until none overlap.
    fn naive_spans(text: &str, values: &[&str]) -> Vec<(usize, usize)> {
        let mut spans: Vec<(usize, usize)> = values
            .iter()
            .flat_map(|v| {
                (0..text.len())
                    .filter(move |&i| text[i..].starts_with(v))
                    .map(move |i| (i, i + v.len()))
            })
            .collect();
        while let Some((i, j)) = (0..spans.len())
            .flat_map(|i| (i + 1..spans.len()).map(move |j| (i, j)))
            .find(|&(i, j)| spans[i].0 < spans[j].1 && spans[j].0 < spans[i].1)
        {
            spans[i] = (spans[i].0.min(spans[j].0), spans[i].1.max(spans[j].1));
            spans.remove(j);
        }
        spans.sort_unstable();
        spans
    }

    /// The spans found for one and for two values equal those of a search that tries every offset, on every small text over two letters.
    #[test]
    fn registered_spans_equal_a_naive_search_on_every_small_input() {
        let singles = two_letter_words(4);
        let pairs = two_letter_words(3);
        for text in std::iter::once(String::new()).chain(two_letter_words(9)) {
            for v in &singles {
                let found =
                    known_spans(&text, &automaton(std::slice::from_ref(v)).unwrap().unwrap());
                assert_eq!(found, naive_spans(&text, &[v]), "{v:?} in {text:?}");
            }
            if text.len() > 7 {
                continue;
            }
            for v in &pairs {
                for w in &pairs {
                    let found =
                        known_spans(&text, &automaton(&[v.clone(), w.clone()]).unwrap().unwrap());
                    assert_eq!(
                        found,
                        naive_spans(&text, &[v, w]),
                        "{v:?} {w:?} in {text:?}"
                    );
                }
            }
        }
    }

    /// A second occurrence that begins inside the partial match of a value whose prefix repeats is masked, the text around it kept.
    #[test]
    fn a_registered_value_with_a_repeating_prefix_is_masked_at_every_occurrence() {
        assert_eq!(
            redact_with("got aaaaaaab then aaaaaaaab end", &known(&["aaaaaaab"])),
            "got *** then a*** end"
        );
    }

    /// No registered substring of a text, whatever bytes around a scanner's anchor it covers, leaves any four bytes of the credential the scanners mask in clear.
    #[test]
    fn a_registered_substring_never_hides_the_password_a_scanner_masks() {
        const SECRET: &str = "QZXWVYQZ";
        let texts = [
            "x1y2z3Server=h;Password=a QZXWVYQZ\nnext",
            "x1y2z3 Server=h; \tPassword=a QZXWVYQZ\nnext",
            "x1y2z3;Server=h;pwd = a QZXWVYQZ;next",
            "x1y2z3 host=db password=QZXWVYQZ end",
            "x1y2z3?a=b&password=QZXWVYQZ end",
            "x1y2z3&p=1?token=QZXWVYQZ end",
            "x1y2z3 postgres://rivet:QZXWVYQZ@db/x end",
        ];
        for text in texts {
            for from in 0..text.len() {
                for len in 8..=14 {
                    let Some(value) = text.get(from..from + len) else {
                        continue;
                    };
                    let shown = redact_with(text, &known(&[value]));
                    let windows = SECRET.as_bytes().windows(4).map(|w| std::str::from_utf8(w));
                    for window in windows.flatten() {
                        assert!(!shown.contains(window), "{value:?} in {text:?}: {shown:?}");
                    }
                }
            }
        }
    }

    /// A value that covers the separator before an ADO password key leaves the key's value masked whole, `;`, `?`, `&` and blanks included, and a line break after the value changes nothing.
    #[test]
    fn a_registered_value_covering_the_separator_before_a_password_key_keeps_the_value_masked() {
        let rows = [
            (
                "Tr0ub4dor;",
                "Server=h;App=Tr0ub4dor;Password=my secret pw\nnext",
                "Server=h;App=***Password=***\nnext",
            ),
            (
                "Tr0ub4dor; ",
                "Server=h;App=Tr0ub4dor; Password=my secret pw\nnext",
                "Server=h;App=***Password=***\nnext",
            ),
            (
                "Tr0ub4dor; \t",
                "Server=h;App=Tr0ub4dor; \tPassword=my secret pw\nnext",
                "Server=h;App=***Password=***\nnext",
            ),
            (
                "r=h;Password",
                "Server=h;Password=a QZXWVYQZhy0mq",
                "Serve***=***",
            ),
            (
                "=h;Passw",
                "Server=h;Password=a QZXWVYQZhy0mq",
                "Server***ord=***",
            ),
            (
                "r=h;Password=a",
                "Server=h;Password=a QZXWVYQZhy0mq",
                "Serve***",
            ),
            (
                "Tr0ub4dor&",
                "GET /x?a=Tr0ub4dor&password=my secret pw end",
                "GET /x?a=***password=*** secret pw end",
            ),
            (
                "Tr0ub4dor?",
                "GET /x/Tr0ub4dor?token=my secret pw end",
                "GET /x/***token=*** secret pw end",
            ),
            (
                "Tr0ub4dor\n",
                "App=Tr0ub4dor\nPassword=my secret pw",
                "App=***Password=*** secret pw",
            ),
        ];
        for (value, text, want) in rows {
            assert_eq!(
                redact_with(text, &known(&[value])),
                want,
                "{value:?} {text:?}"
            );
        }
    }

    /// Eight times the text costs about eight times the CPU for each hostile shape of registered values and text, and the output is exact.
    #[test]
    fn masking_registered_values_is_linear_on_a_hostile_text() {
        use crate::test_budget::{SCALE, SMALL, linear_cost};
        type Shape = (&'static str, fn(usize) -> (Vec<String>, String, String));
        let shapes: [Shape; 6] = [
            ("blank value, blanks then =", |n| {
                (
                    known(&["        "]),
                    format!("{}=", " ".repeat(n)),
                    "***=".into(),
                )
            }),
            ("300 values, no hit", |n| {
                let values: Vec<String> =
                    (0..300).map(|i| format!("Tok{i:05}-0123456789")).collect();
                let refs: Vec<&str> = values.iter().map(String::as_str).collect();
                (known(&refs), "x".repeat(n), "x".repeat(n))
            }),
            ("one long value, hits everywhere", |n| {
                (known(&[&"a".repeat(n / 16)]), "a".repeat(n), MASK.into())
            }),
            ("a mask forms a value again, once per value", |n| {
                (
                    known(&["Passw0rd*"]),
                    format!("{}*", "Passw0rd".repeat(n / 8)),
                    "*".repeat(2 * (n / 8) + 1),
                )
            }),
            ("a mask forms a value again, three masks", |n| {
                (
                    known(&["Passw0rd***"]),
                    format!("{}***", "Passw0rd".repeat(n / 8)),
                    MASK.into(),
                )
            }),
            ("ab overlap", |n| {
                (
                    known(&["abababab", "babababa"]),
                    "ab".repeat(n / 2),
                    MASK.into(),
                )
            }),
        ];
        for (label, shape) in shapes {
            let (known_small, small, want_small) = shape(SMALL / 4);
            let (known_large, large, want_large) = shape(SMALL / 4 * SCALE);
            let (got_small, got_large) = linear_cost(
                label,
                (known_small, small),
                (known_large, large),
                |(known, text): &(Vec<String>, String)| redact_with(text, known),
            );
            assert_eq!(got_small, want_small, "{label}: small");
            assert_eq!(got_large, want_large, "{label}: large");
        }
    }

    /// Text with no anchor and no overlap is masked exactly as a plain replace of each value would.
    #[test]
    fn masking_without_anchors_or_overlaps_equals_a_plain_replace() {
        let values = ["Tk7#nQ2wLm", "Rb5$vH9xZc"];
        let known = known(&values);
        for text in [
            "none here",
            "Tk7#nQ2wLm",
            "x Tk7#nQ2wLm y Rb5$vH9xZc z Tk7#nQ2wLm",
            "Tk7%23nQ2wLm and Rb5%24vH9xZc",
            "Tk7#nQ2wLmRb5$vH9xZc",
        ] {
            let plain = known
                .iter()
                .fold(text.to_string(), |acc, v| acc.replace(v.as_str(), MASK));
            assert_eq!(redact_with(text, &known), plain, "{text}");
        }
    }

    /// A registered value that ends where a scanner anchor starts masks the value and leaves the anchor to the scanner, as a plain replace did.
    #[test]
    fn a_registered_value_ending_at_a_scanner_anchor_leaves_no_fragment() {
        let rows = [
            (
                "hunter2 hunter2",
                "x hunter2 hunter2postgres://rivet:OtherPw1@db/x",
                "x ***postgres://REDACTED@db/x",
            ),
            (
                "s3cr3t!4dor",
                "s3cr3t!4dorpassword=OtherPw1 x",
                "***password=*** x",
            ),
            (
                "a QZQZQZ",
                "a QZQZQZpostgres://u:KKKK@h",
                "***postgres://REDACTED@h",
            ),
        ];
        for (value, text, want) in rows {
            assert_eq!(redact_with(text, &known(&[value])), want, "{text}");
        }
    }

    /// A registered value that covers the `;` ending a libpq bare value leaves no tail of that value visible.
    #[test]
    fn a_registered_value_covering_the_semicolon_that_ends_a_bare_value_leaves_no_tail() {
        let rows = [
            (
                ";Tr0ub4dor",
                "host=db password=my secret pw;Tr0ub4dor end",
                "host=db password=****** end",
            ),
            (
                ";App=Tr0ub4dor",
                "host=db password=my secret pw;App=Tr0ub4dor",
                "host=db password=******",
            ),
        ];
        for (value, text, want) in rows {
            assert_eq!(redact_with(text, &known(&[value])), want, "{text}");
        }
    }

    /// A registered value that changes where a scanner finds a boundary when masked first does not expose what the scanner alone hides.
    #[test]
    fn masking_a_registered_value_does_not_move_a_scanner_boundary() {
        let value = "d;= '=d?'pwd=  \u{e9}QZ";
        let text = "@\tokend;= '=d?'pwd=  \u{e9}QZpwd==\"=d;= '=d?'pwd=  \u{e9}QZ\u{e9}token;KK";
        let out = redact_with(text, &known(&[value]));
        assert!(!out.contains("KK") && !out.contains("QZ"), "{out}");
    }

    /// A mask and the text next to it that form a second registered value are masked as that value, whichever order the values registered in.
    #[test]
    fn a_mask_and_its_neighbour_forming_a_registered_value_are_masked_again() {
        for values in [["zzzzzzzz", "****abcd"], ["****abcd", "zzzzzzzz"]] {
            assert_eq!(
                redact_with("*zzzzzzzzabcd", &known(&values)),
                MASK,
                "{values:?}"
            );
        }
    }

    /// What a plain replace of the registered values followed by the scanners printed, the order the scanners ran in before the registered values were left to read.
    fn replace_then_scan(text: &str, known: &[String]) -> String {
        let plain = known
            .iter()
            .fold(text.to_string(), |acc, v| acc.replace(v.as_str(), MASK));
        redact_query_secrets(&redact_url_passwords(&redact_keyword_passwords(&plain)))
    }

    /// The count of bytes of `text` that are one of `letters`.
    fn letters_in(text: &str, letters: &str) -> usize {
        text.chars().filter(|c| letters.contains(*c)).count()
    }

    /// A xorshift generator, seeded, so a failing input is the same on every run.
    struct Xorshift(u64);

    impl Xorshift {
        #[expect(clippy::as_conversions)]
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }

        fn token<'a>(&mut self, tokens: &[&'a str]) -> &'a str {
            tokens[self.below(tokens.len())]
        }
    }

    /// What the output for `text` shows that it must not: a registered value, or a `letters` or `K` byte that the scanners alone or a plain replace hid.
    fn exposure(text: &str, known: &[String], nfa: &NFA, letters: &str) -> Option<String> {
        let out = redact_by(text, Some(nfa));
        let plain = replace_then_scan(text, known);
        let scanned = redact_by(text, None);
        let again = redact_by(&out, Some(nfa));
        let held = known
            .iter()
            .any(|f| out.contains(f.as_str()) || again.contains(f.as_str()));
        let more = letters_in(&out, "K") > letters_in(&scanned, "K").min(letters_in(&plain, "K"))
            || letters_in(&out, letters) > letters_in(&plain, letters);
        (held || more).then(|| format!("{out:?} (plain {plain:?}, scanners {scanned:?})"))
    }

    /// A registered value is masked in the base64 text it leaves in a stream at each of the three byte alignments, standard and URL-safe alphabets.
    #[test]
    fn a_registered_value_is_masked_in_its_base64_at_every_alignment() {
        use base64::Engine as _;
        let value = "Cq0b1c9d4e5f6a7b@:/?#&\u{c9}zZk8f7e6d5c4b3a29";
        mask_value_in_output(value);
        for lead in ["", "x", "xy", "rivet:", "ab:"] {
            for engine in [
                &base64::engine::general_purpose::STANDARD,
                &base64::engine::general_purpose::URL_SAFE,
            ] {
                let header = engine.encode(format!("{lead}{value}"));
                let shown = redact_secrets(&format!("authorization: Basic {header} | next"));
                for run in header.as_bytes()[4..header.len() - 4].windows(16) {
                    let run = std::str::from_utf8(run).unwrap();
                    assert!(
                        !shown.contains(run),
                        "lead {lead:?}: {run} survives in {shown}"
                    );
                }
                assert!(shown.ends_with(" | next"), "{shown}");
            }
        }
    }

    /// The base64 run of a registered value masks exactly the characters its own bytes decide, whatever precedes and follows it in the stream.
    #[test]
    fn a_registered_values_base64_masks_exactly_the_characters_its_bytes_decide() {
        use base64::Engine as _;
        let value = "Vn7d2e4f6a8b1c3e@:/?#&\u{c9}x9y8z7w6";
        mask_value_in_output(value);
        for engine in [
            &base64::engine::general_purpose::STANDARD_NO_PAD,
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        ] {
            for lead in 0..3usize {
                for suffix in ["", ":", ":z", ":zq"] {
                    let stream = format!("{}{value}{suffix}", &"Qr"[..lead]);
                    let text = engine.encode(&stream);
                    let first = (8 * lead).div_ceil(6);
                    let last = 8 * (lead + value.len()) / 6;
                    let want = format!("got {}***{} end", &text[..first], &text[last..]);
                    assert_eq!(
                        redact_secrets(&format!("got {text} end")),
                        want,
                        "lead {lead}, suffix {suffix:?}"
                    );
                }
            }
        }
    }

    /// `base64_runs` returns each distinct run once and none shorter than a registrable value.
    #[test]
    fn base64_runs_are_distinct_and_never_shorter_than_the_minimum() {
        assert!(base64_runs("abcd").is_empty());
        assert_eq!(base64_runs("Zk3Qm9Xr2LpT").len(), 3);
        let both = base64_runs("????>>>>????");
        assert_eq!(both.len(), 6, "{both:?}");
        assert!(both.iter().all(|run| run.len() >= MIN_MASKED_LEN));
    }

    /// Every text of up to five tokens, with each of three registered values among them, hides all that the scanners and a plain replace hid.
    #[test]
    fn registered_masking_hides_all_on_every_short_text() {
        const TOKENS: [&str; 8] = ["V", "pwd=", "postgres://", "KK", ";", " ", "@", "?"];
        let mut broken = Vec::new();
        for value in ["QZQZQZQZ", ";QZQZQZQZ", "QZ QZQZQZ"] {
            let known = known(&[value]);
            let nfa = automaton(&known).unwrap().unwrap();
            let mut texts: Vec<Vec<usize>> = vec![Vec::new()];
            let mut level = texts.clone();
            for _ in 0..5 {
                level = level
                    .iter()
                    .flat_map(|t| (0..TOKENS.len()).map(move |i| [t.clone(), vec![i]].concat()))
                    .collect();
                texts.extend(level.iter().cloned());
            }
            for picks in texts {
                let text: String = picks
                    .iter()
                    .map(|&i| if i == 0 { value } else { TOKENS[i] })
                    .collect();
                if let Some(why) = exposure(&text, &known, &nfa, "QZ") {
                    broken.push(format!("{value:?} {text:?} -> {why}"));
                }
            }
        }
        assert_eq!(
            broken[..broken.len().min(8)],
            Vec::<String>::new(),
            "{} exposed",
            broken.len()
        );
    }

    /// Over 400000 seeded random texts and registered values, the output holds no registered value and no byte of a credential or a registered value that the scanners alone, or a plain replace followed by the scanners, hid.
    #[test]
    fn registered_masking_hides_all_that_the_scanners_and_a_plain_replace_hid() {
        const TEXT: [&str; 38] = [
            "password",
            "pwd",
            "Password",
            "PWD",
            "=",
            "=",
            ";",
            ";",
            " ",
            "\t",
            "\n",
            "?",
            "&",
            "@",
            ":",
            "//",
            "postgres://",
            "pg://",
            "u",
            "a",
            "h",
            "KK",
            "KKKK",
            "'",
            "\"",
            "{",
            "}",
            "%",
            "token",
            "sig",
            "\\",
            "V",
            "V",
            "V",
            "W",
            "W",
            "\u{e9}",
            "*",
        ];
        const VALUE: [&str; 23] = [
            "Q", "Z", "QZ", ";", "=", "&", "?", "@", ":", "/", " ", "\t", "\n", "'", "{", "\\",
            "p", "w", "d", "password", "pwd", "\u{e9}", "*",
        ];
        const OTHER: [&str; 12] = [
            "X", "J", "XJ", ";", "=", "&", "?", "@", ":", " ", "pwd", "*",
        ];
        let mut rng = Xorshift(0x9E37_79B9_7F4A_7C15);
        let mut broken = Vec::new();
        let build = |tokens: &[&str], letters: &str, rng: &mut Xorshift| {
            let mut value = String::new();
            while value.len() < 8 || letters_in(&value, letters) == 0 {
                value.push_str(rng.token(tokens));
            }
            value
        };
        for _ in 0..20_000 {
            let value = build(&VALUE, "QZ", &mut rng);
            let other = build(&OTHER, "XJ", &mut rng);
            let two = rng.below(4) == 0;
            let values: Vec<&str> = if two {
                vec![&value, &other]
            } else {
                vec![&value]
            };
            let known = known(&values);
            let nfa = automaton(&known).unwrap().unwrap();
            let letters = if two { "QZXJ" } else { "QZ" };
            for _ in 0..20 {
                let mut text = String::new();
                for _ in 0..3 + rng.below(12) {
                    match rng.token(&TEXT) {
                        "V" => text.push_str(&value),
                        "W" if two => text.push_str(&other),
                        "W" => text.push('a'),
                        token => text.push_str(token),
                    }
                }
                if let Some(why) = exposure(&text, &known, &nfa, letters) {
                    broken.push(format!("{values:?} {text:?} -> {why}"));
                }
            }
        }
        assert_eq!(
            broken[..broken.len().min(8)],
            Vec::<String>::new(),
            "{} of 400000 exposed",
            broken.len()
        );
    }
}

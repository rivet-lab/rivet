//! YAML scaffold generation for `rivet init`.

use crate::config::SourceType;
use crate::config::capability::EngineCapabilities as _;
use crate::config::load::LoadTargetKind;
use crate::error::Result;
use crate::scalar::{to_i64, to_u32};
use crate::tuning::memory::{DEFAULT_MEM_BUDGET_MB, estimate_peak_rss_mb, per_worker_rss_mb};

use crate::init::partition::PartitionPick;
use crate::init::{InitYamlDestination, TableInfo, TableStrategy as _};
use crate::source::init::{CdcBaseline, CdcStream, Unquoted};

/// Split "schema.table" or just "table" into (schema, table).
pub(super) fn parse_table(table: &str) -> (String, &str) {
    match table.split_once('.') {
        Some((s, t)) => (s.to_string(), t),
        None => ("public".to_string(), table),
    }
}

/// What the scaffold decided while rendering, recorded where each line is emitted.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ScaffoldDecisions {
    /// A CDC export carries a first-run baseline (`initial: snapshot` / `backfill: auto`).
    pub has_baseline: bool,
    /// A top-level `load:` block was written.
    pub has_load: bool,
    /// The `load:` block gives the tables a base and a buffer (written, or the warehouse default).
    pub compacts: bool,
    /// A CDC export names no baseline (a table called `snapshot`).
    pub cdc_without_baseline: bool,
    /// An export runs in a delta mode (`cdc` / `incremental`).
    pub has_delta: bool,
    /// The `load:` block was left out because the loader refuses this CDC stream.
    pub load_refused: bool,
    /// A `columns:` line uses the default `decimal(38,18)`.
    pub decimal_review: bool,
    /// Tables left out of the config, in config order.
    pub skipped: Vec<String>,
    /// Each left-out table with its reason, one line each, in config order.
    pub skip_reasons: Vec<String>,
    /// Exports with no cursor / time column, in config order.
    pub needs_cursor: Vec<String>,
    /// Incremental exports whose cursor misses updates, in config order.
    pub insert_only: Vec<String>,
    /// Forced-chunked exports written as `full` for want of a key, in config order.
    pub no_chunk_key: Vec<String>,
}

/// A rendered scaffold and the decisions behind it.
pub(crate) struct Scaffold {
    pub text: String,
    pub decisions: ScaffoldDecisions,
}

/// Test sugar: the rendered text of a single-table scaffold.
#[cfg(test)]
pub(super) fn generate_config(
    info: &TableInfo,
    source_url: &str,
    provenance: &crate::init::SourceProvenance,
    dest: &InitYamlDestination,
    mode_override: Option<&str>,
    tls: Option<&crate::config::TlsConfig>,
) -> Result<String> {
    Ok(scaffold_table(
        info,
        crate::init::source_type_of(source_url)?,
        provenance,
        dest,
        mode_override,
        tls,
    )?
    .text)
}

/// Test sugar: the rendered text of a schema-wide scaffold.
#[cfg(test)]
pub(super) fn generate_schema_config(
    infos: &[TableInfo],
    source_url: &str,
    provenance: &crate::init::SourceProvenance,
    scope_label: &str,
    dest: &InitYamlDestination,
    mode_override: Option<&str>,
    tls: Option<&crate::config::TlsConfig>,
) -> Result<String> {
    Ok(scaffold_schema(
        infos,
        crate::init::source_type_of(source_url)?,
        provenance,
        scope_label,
        dest,
        mode_override,
        tls,
    )?
    .text)
}

/// The line every scaffolded CDC export bounds its drain with.
const BOUNDED_DRAIN_LINE: &str =
    "      until_current: true  # drain to the current log end and exit (good for a scheduler)";

/// The line a CDC export scaffolded against a PostgreSQL standby carries instead.
const STANDBY_DRAIN_LINE: &str = "      until_current: false  # the source is a standby (in recovery), where a bounded drain is refused; this reads to the end of the replayed log and exits (good for a scheduler)";

/// The scaffold as its source runs it: against a PostgreSQL standby every bounded CDC drain becomes unbounded.
pub(super) fn for_source(
    text: String,
    source_type: Option<SourceType>,
    in_recovery: impl FnOnce() -> bool,
) -> String {
    if source_type.is_some_and(|st| crate::engines::of(st).init().standby_drains_unbounded)
        && text.contains(BOUNDED_DRAIN_LINE)
        && in_recovery()
    {
        return wrap_comments(&text.replace(BOUNDED_DRAIN_LINE, STANDBY_DRAIN_LINE));
    }
    text
}

pub(super) fn scaffold_table(
    info: &TableInfo,
    st: SourceType,
    provenance: &crate::init::SourceProvenance,
    dest: &InitYamlDestination,
    mode_override: Option<&str>,
    tls: Option<&crate::config::TlsConfig>,
) -> Result<Scaffold> {
    let qualified_table =
        if info.found_by_its_bare_name() || !crate::engines::of(st).init().header_names_schema {
            info.table.clone()
        } else {
            format!("{}.{}", info.schema, info.table)
        };
    #[expect(clippy::as_conversions)]
    let row_note = if info.row_estimate > 1_000_000 {
        format!("~{:.1}M rows", info.row_estimate as f64 / 1_000_000.0)
    } else if info.row_estimate > 1_000 {
        format!("~{:.0}K rows", info.row_estimate as f64 / 1_000.0)
    } else {
        format!("~{} rows", info.row_estimate)
    };
    let header = format!(
        "# Generated by rivet init — {} ({row_note})",
        one_line_comment(&qualified_table)
    );

    let unbounded = table_has_unbounded_decimal_columns(info);
    let mut d = ScaffoldDecisions {
        decimal_review: unbounded,
        ..Default::default()
    };
    let mut lines = config_header_lines(st, &header, unbounded, provenance, tls);
    lines.push("exports:".to_string());
    lines.extend(export_block_lines(
        info,
        st,
        dest,
        mode_override,
        false,
        true,
        0,
        None,
        &mut d,
    ));
    let mode = mode_override.unwrap_or_else(|| info.suggest_mode());
    let compactable = matches!(mode, "incremental" | "cdc");
    let cdc_source = (mode == "cdc").then_some(st);
    lines.extend(load_block_lines(dest, compactable, cdc_source, &mut d));
    Ok(Scaffold {
        text: wrap_comments(&(lines.join("\n") + "\n")),
        decisions: d,
    })
}

/// One change stream over all readable tables, with the batch export of each as its baseline recipe.
fn one_stream_lines(
    readable: &[&TableInfo],
    skipped: &[&TableInfo],
    st: SourceType,
    dest: &InitYamlDestination,
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    let mut lines = Vec::new();
    lines.push(
        "# One CDC stream over ALL tables (one slot / one server_id) — review before running."
            .to_string(),
    );
    lines.push(
        "# The batch exports are the stream's baseline RECIPES (paired by table): they say \
         HOW to read a table — keyset / range / full, as a batch export would — and the \
         stream runs them once, after the anchor, into its own `snapshot/`. `rivet run` \
         skips them on its own; `rivet run -e <table>` exports one alone."
            .to_string(),
    );
    lines.push("exports:".to_string());
    for info in skipped {
        lines.push(skip_line(
            d,
            "",
            &info.table,
            "its name cannot be a `table:` shortcut (letters/digits/_ segments, its own \
             case-fold on PostgreSQL), so it cannot be a backfill recipe and is not in the \
             stream — export it with `query:` in its own batch export, or capture it in a \
             second `mode: cdc` export with `initial: snapshot`.",
        ));
    }
    for info in readable {
        lines.extend(export_block_lines(
            info,
            st,
            dest,
            Some(recipe_mode(info)),
            true,
            false,
            0,
            None,
            d,
        ));
    }
    let readable: Vec<TableInfo> = readable.iter().copied().cloned().collect();
    lines.extend(cdc_multiplex_export_lines(&readable, st, dest, d));
    lines
}

pub(super) fn scaffold_schema(
    infos: &[TableInfo],
    st: SourceType,
    provenance: &crate::init::SourceProvenance,
    scope_label: &str,
    dest: &InitYamlDestination,
    mode_override: Option<&str>,
    tls: Option<&crate::config::TlsConfig>,
) -> Result<Scaffold> {
    let cdc_source = infos
        .iter()
        .any(|i| mode_override.unwrap_or_else(|| i.suggest_mode()) == "cdc")
        .then_some(st);
    let header = format!(
        "# Generated by rivet init — {}",
        one_line_comment(scope_label)
    );
    let unbounded = infos.iter().any(table_has_unbounded_decimal_columns);
    let mut d = ScaffoldDecisions {
        decimal_review: unbounded,
        ..Default::default()
    };
    let mut lines = config_header_lines(st, &header, unbounded, provenance, tls);
    let consolidate_cdc =
        mode_override == Some("cdc") && infos.len() > 1 && recipe_baseline_engine(infos, st);
    let (readable, skipped): (Vec<&TableInfo>, Vec<&TableInfo>) = if consolidate_cdc {
        infos.iter().partition(|i| recipe_readable(i, st))
    } else {
        (Vec::new(), Vec::new())
    };
    if consolidate_cdc && !readable.is_empty() {
        lines.extend(one_stream_lines(&readable, &skipped, st, dest, &mut d));
        lines.extend(load_block_lines(dest, true, cdc_source, &mut d));
        return Ok(Scaffold {
            text: wrap_comments(&(lines.join("\n") + "\n")),
            decisions: d,
        });
    }

    let dest_note = if dest.is_bucket() {
        "# One export per table/view — per-table prefix `exports/<name>/` under the given bucket; review modes before running."
    } else {
        "# One export per table/view — review modes and destinations before running."
    };
    lines.push(dest_note.to_string());
    lines.push("exports:".to_string());
    let names: Vec<&str> = infos.iter().map(|i| i.table.as_str()).collect();
    let idents = unique_cdc_idents(&names);
    for (ordinal, info) in infos.iter().enumerate() {
        lines.extend(export_block_lines(
            info,
            st,
            dest,
            mode_override,
            false,
            infos.len() == 1,
            ordinal,
            idents.get(ordinal).map(String::as_str),
            &mut d,
        ));
    }
    let compactable = infos.iter().any(|i| {
        matches!(
            mode_override.unwrap_or_else(|| i.suggest_mode()),
            "incremental" | "cdc"
        )
    });
    lines.extend(load_block_lines(dest, compactable, cdc_source, &mut d));
    Ok(Scaffold {
        text: wrap_comments(&(lines.join("\n") + "\n")),
        decisions: d,
    })
}

/// Maximum column width for scaffolded comment lines.
const COMMENT_WRAP_WIDTH: usize = 100;

/// The `# SKIPPED` comment for `table`, recording the table and its reason in `d`.
fn skip_line(d: &mut ScaffoldDecisions, kind: &str, table: &str, reason: &str) -> String {
    let name = yaml_quote_if_needed(table);
    d.skipped.push(table.to_string());
    d.skip_reasons.push(format!("{kind}{name}: {reason}"));
    format!("  # SKIPPED {kind}{name}: {reason}")
}

/// The `# SKIPPED` comment for a table whose name cannot be a `table:` shortcut, naming the gate and the way out.
fn skip_ungated_name(
    d: &mut ScaffoldDecisions,
    info: &TableInfo,
    source_type: SourceType,
) -> String {
    if crate::engines::of(source_type).init().table_only {
        return skip_line(
            d,
            "collection ",
            &info.table,
            "its name cannot pass the `table:` identifier gate (letters/digits/_ segments, at \
             most one dot), and `table:` is the only export form MongoDB supports — rename the \
             collection or export it with another tool.",
        );
    }
    skip_line(
        d,
        "",
        &info.table,
        "its name cannot pass the `table:` identifier gate (letters/digits/_ segments, at most \
         one dot), and a CDC export reads its baseline through `table:` — rename the table, or \
         export it with `query:` in a batch mode.",
    )
}

/// Whether a YAML parser reads `c` as a line break or refuses it as non-printable.
fn is_yaml_special(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{2028}' | '\u{2029}' | '\u{FEFF}' | '\u{FFFE}' | '\u{FFFF}'
        )
}

/// `text` as one comment line: every line break or non-printable character becomes a space.
fn one_line_comment(text: &str) -> String {
    text.chars()
        .map(|c| if is_yaml_special(c) { ' ' } else { c })
        .collect()
}

/// Word-wrap every comment in the scaffolded YAML so no line exceeds [`COMMENT_WRAP_WIDTH`].
fn wrap_comments(yaml: &str) -> String {
    let mut out = String::with_capacity(yaml.len());
    let mut in_query = false;
    for line in yaml.split_inclusive('\n') {
        let nl = line.ends_with('\n');
        let content = line.strip_suffix('\n').unwrap_or(line);
        let body = content.trim_start();
        let indent = content.len() - body.len();
        if in_query && indent > 4 {
            out.push_str(line);
            continue;
        }
        in_query = body == "query: >";
        if body.starts_with("query: \"") || content.chars().count() <= COMMENT_WRAP_WIDTH {
            out.push_str(line);
            continue;
        }
        match comment_split(content) {
            Some((prefix, comment)) => {
                let indent: String = content.chars().take_while(|c| *c == ' ').collect();
                out.push_str(&wrap_comment(prefix, &indent, comment));
                if nl {
                    out.push('\n');
                }
            }
            None => out.push_str(line),
        }
    }
    out
}

/// Split a line at the start of a YAML comment that is NOT inside a quoted scalar → `(prefix, comment_text)`, where `prefix` is everything up to (not including) the `#` and `comment_text` is the comment with its `#` and one leading space stripped.
fn comment_split(line: &str) -> Option<(&str, &str)> {
    let trimmed = line.trim_start();
    if let Some(rest) = trimmed.strip_prefix('#') {
        let prefix = line.strip_suffix(trimmed).unwrap_or_default();
        return Some((prefix, rest.trim_start()));
    }
    let (mut in_s, mut in_d, mut in_bt, mut brackets) = (false, false, false, 0usize);
    let bytes = line.as_bytes();
    for (i, &c) in bytes.iter().enumerate() {
        let quoted = in_s || in_d || in_bt || brackets > 0;
        match c {
            b'\'' if !in_d && !in_bt => in_s = !in_s,
            b'"' if !in_s && !in_bt => in_d = !in_d,
            b'`' if !in_s && !in_d => in_bt = !in_bt,
            b'[' if !in_s && !in_d && !in_bt => brackets += 1,
            b']' if !in_s && !in_d && !in_bt => brackets -= usize::from(brackets > 0),
            b'#' if !quoted && line.get(..i).is_some_and(|head| head.ends_with(' ')) => {
                return Some((line.get(..i)?, line.get(i + 1..)?.trim_start()));
            }
            _ => {}
        }
    }
    None
}

/// Greedily word-wrap `comment` so the first line is `prefix# …` and each continuation line is `indent# …`, none exceeding [`COMMENT_WRAP_WIDTH`] (except a single word longer than the budget, which takes its own line).
fn wrap_comment(prefix: &str, indent: &str, comment: &str) -> String {
    let mut lines: Vec<String> = Vec::new();
    let mut cur = format!("{prefix}# ");
    let mut has_word = false;
    for word in comment.split_whitespace() {
        let extra = usize::from(has_word) + word.chars().count();
        if has_word && cur.chars().count() + extra > COMMENT_WRAP_WIDTH {
            lines.push(cur);
            cur = format!("{indent}# {word}");
        } else {
            if has_word {
                cur.push(' ');
            }
            cur.push_str(word);
        }
        has_word = true;
    }
    lines.push(cur);
    lines.join("\n")
}

fn config_header_lines(
    source_type: SourceType,
    title_line: &str,
    unbounded_decimal_note: bool,
    provenance: &crate::init::SourceProvenance,
    tls: Option<&crate::config::TlsConfig>,
) -> Vec<String> {
    let mut lines = vec![
        title_line.to_string(),
        "# Review and adjust before running: rivet check -c <this file>".to_string(),
    ];
    if unbounded_decimal_note {
        lines.push(
            "# NOTE: some exports use default decimal(p,s) for NUMERIC without precision in the DDL — search for \"# REVIEW:\" under columns:."
                .to_string(),
        );
    }
    lines.push("".to_string());
    lines.extend([
        "source:".to_string(),
        format!("  type: {}", source_type.label()),
        source_url_line(provenance),
    ]);
    if let Some(t) = tls {
        lines.push(tls_line(t));
    }
    lines.push("".to_string());
    lines
}

/// Render `--tls` / `--tls-ca` as the scaffold's `source.tls:` block.
fn tls_line(t: &crate::config::TlsConfig) -> String {
    let mode = t.mode.to_string();
    match (&t.ca_file, t.mode) {
        (Some(ca), _) => format!(
            "  tls: {{ mode: {mode}, ca_file: {} }}",
            yaml_quote_if_needed(ca)
        ),
        (None, crate::config::TlsMode::Disable) => format!(
            "  tls: {{ mode: {mode} }}  # explicit remote-plaintext opt-in (--tls disable): only on a trusted network path"
        ),
        (None, _) => format!("  tls: {{ mode: {mode} }}"),
    }
}

/// The `source:` connection line for the scaffold, matching how the user supplied the URL so the prescribed next steps inherit a working connection.
fn source_url_line(provenance: &crate::init::SourceProvenance) -> String {
    match provenance {
        crate::init::SourceProvenance::Inline => {
            "  url_env: DATABASE_URL  # export DATABASE_URL='<your-url>' before running".to_string()
        }
        crate::init::SourceProvenance::Env(var) => {
            format!(
                "  url_env: {}  # reads the variable you already exported",
                yaml_quote_if_needed(var)
            )
        }
        crate::init::SourceProvenance::File(path) => {
            format!(
                "  url_file: {}  # reads the URL from this file (keep it out of version control)",
                yaml_quote_if_needed(path)
            )
        }
    }
}

/// The per-export path segment: the table name, or `<schema>__<table>` for a non-`public` PostgreSQL table.
fn export_segment(info: &TableInfo, source_type: SourceType) -> String {
    if crate::engines::of(source_type).init().path_names_schema && info.schema != "public" {
        format!("{}__{}", info.schema, info.table)
    } else {
        info.table.clone()
    }
}

/// `exports/<table>/` in the bucket, or `exports/<schema>__<table>/` for non-`public` PostgreSQL.
fn table_export_prefix(
    info: &TableInfo,
    source_type: SourceType,
    mode: &str,
    stem: Option<&str>,
) -> String {
    format!("exports/{}", export_dir(info, source_type, mode, stem))
}

/// `<segment>/` of `mode`, under `<stem>/` for a CDC export of an `-o` config.
fn export_dir(info: &TableInfo, source_type: SourceType, mode: &str, stem: Option<&str>) -> String {
    let seg = format!("{}/", mode_segment(info, source_type, mode));
    match mode {
        "cdc" => stem_dir(stem, &seg),
        _ => seg,
    }
}

/// `dir` under `<stem>/` when an `-o` stem names the config.
fn stem_dir(stem: Option<&str>, dir: &str) -> String {
    match stem {
        Some(s) => format!("{s}/{dir}"),
        None => dir.to_string(),
    }
}

/// `name` prefixed with the `-o` stem (`<stem>_<name>`), so two configs never name one checkpoint.
fn stemmed(stem: Option<&str>, name: &str) -> String {
    match seeded!("init-cdc-checkpoint-shared-by-name", None, stem) {
        Some(s) => format!("{s}_{name}"),
        None => name.to_string(),
    }
}

/// The per-export path segment of `mode`: [`export_segment`], with `_cdc` for a CDC export.
fn mode_segment(info: &TableInfo, source_type: SourceType, mode: &str) -> String {
    let seg = export_segment(info, source_type);
    if mode == "cdc" {
        format!(
            "{seg}{}",
            seeded!("init-cdc-shares-batch-name", "", CDC_NAME_SUFFIX)
        )
    } else {
        seg
    }
}

/// What a CDC scaffold appends to the table's export name and path segment, so a batch and a CDC export of one table never share a name (the state keys a load spec by export name) or nest one prefix inside the other.
const CDC_NAME_SUFFIX: &str = "_cdc";

/// Emit a YAML scalar that is unambiguous for any plain-text value the user could pass via `--gcs-bucket` / `--s3-region` / `--gcs-credentials-file`.
pub(super) fn yaml_quote_if_needed(v: &str) -> String {
    if needs_yaml_quoting(v) {
        yaml_double_quote(v)
    } else {
        v.to_string()
    }
}

fn needs_yaml_quoting(v: &str) -> bool {
    if v.is_empty() {
        return true;
    }
    if v.trim() != v {
        return true;
    }
    let lower = v.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "true" | "false" | "yes" | "no" | "on" | "off" | "null" | "~"
    ) {
        return true;
    }
    if v.parse::<i64>().is_ok() || v.parse::<f64>().is_ok() {
        return true;
    }
    if let Some(first) = v.chars().next()
        && matches!(
            first,
            '!' | '&'
                | '*'
                | '@'
                | '`'
                | '|'
                | '>'
                | '%'
                | '?'
                | ':'
                | '-'
                | '['
                | ']'
                | '{'
                | '}'
                | ','
                | '#'
                | '\''
                | '"'
        )
    {
        return true;
    }
    let bytes: Vec<char> = v.chars().collect();
    for (i, c) in bytes.iter().enumerate() {
        if is_yaml_special(*c) {
            return true;
        }
        if matches!(c, '[' | ']' | '{' | '}' | ',' | '"' | '\'' | '\\' | '\t') {
            return true;
        }
        let after_blank = bytes
            .get(..i)
            .and_then(<[char]>::last)
            .is_some_and(|p| p.is_whitespace());
        if *c == '#' && after_blank {
            return true;
        }
        if *c == ':' {
            let next = bytes.get(i + 1);
            if next.is_none_or(|n| n.is_whitespace()) {
                return true;
            }
        }
    }
    false
}

fn yaml_double_quote(v: &str) -> String {
    let mut s = String::with_capacity(v.len() + 2);
    s.push('"');
    for c in v.chars() {
        match c {
            '\\' => s.push_str("\\\\"),
            '"' => s.push_str("\\\""),
            '\n' => s.push_str("\\n"),
            '\r' => s.push_str("\\r"),
            '\t' => s.push_str("\\t"),
            #[expect(clippy::as_conversions)]
            c if is_yaml_special(c) && (c as u32) <= 0xFF => {
                #[expect(clippy::as_conversions)]
                s.push_str(&format!("\\x{:02X}", c as u32));
            }
            #[expect(clippy::as_conversions)]
            c if is_yaml_special(c) => s.push_str(&format!("\\u{:04X}", c as u32)),
            c => s.push(c),
        }
    }
    s.push('"');
    s
}

/// Return true for column data types that Rivet cannot safely auto-map without explicit precision/scale (NUMERIC / DECIMAL family).
fn is_decimal_type(data_type: &str) -> bool {
    let t = data_type.to_ascii_lowercase();
    t == "numeric" || t == "decimal"
}

/// Mirror of the validation in [`crate::config::models::validate_table_shortcut_ident`].
fn quote_ident(part: &str, source_type: SourceType) -> String {
    crate::sql::dialect::quote_for_source(source_type, part)
}

/// The `query:` lines reading `col_list` from `relation`.
fn export_query_lines(col_list: &str, relation: &str) -> Vec<String> {
    if seeded!(
        "init-name-folded-into-query",
        false,
        col_list
            .chars()
            .chain(relation.chars())
            .any(is_yaml_special)
    ) {
        return vec![format!(
            "    query: {}",
            yaml_double_quote(&format!("SELECT {col_list} FROM {relation}"))
        )];
    }
    vec![
        "    query: >".to_string(),
        format!("      SELECT {col_list}"),
        format!("      FROM {relation}"),
    ]
}

/// The quoted relation an export of `info` reads, quoted per part before the parts are joined, so a dot inside a name stays inside it.
fn quote_relation(info: &TableInfo, source_type: SourceType) -> String {
    let table = quote_ident(&info.table, source_type);
    if qualified_table_of(info, source_type) == info.table {
        table
    } else {
        format!("{}.{table}", quote_ident(&info.schema, source_type))
    }
}

fn is_simple_pg_ident(s: &str) -> bool {
    let parts: Vec<&str> = s.split('.').collect();
    if parts.is_empty() || parts.len() > 2 {
        return false;
    }
    parts.iter().all(|p| {
        let mut chars = p.chars();
        match chars.next() {
            Some(c) if c.is_ascii_lowercase() || c == '_' => {
                chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            }
            _ => false,
        }
    })
}

/// `true` when the table exports at least one `DECIMAL`/`NUMERIC` column whose precision/scale are missing from introspection (`numeric` without `(p,s)` in DDL).
pub(super) fn table_has_unbounded_decimal_columns(info: &TableInfo) -> bool {
    info.columns.iter().any(|c| {
        is_decimal_type(&c.data_type)
            && !matches!(
                (c.numeric_precision.as_ref(), c.numeric_scale.as_ref()),
                (Some(_), Some(_))
            )
    })
}

/// Default `decimal(p,s)` when DDL has no `(precision, scale)` for `numeric`/`decimal`.
const INIT_UNBOUNDED_DECIMAL_DEFAULT_PRECISION: u32 = 38;
const INIT_UNBOUNDED_DECIMAL_DEFAULT_SCALE: u32 = 18;

/// Present on generated `columns:` lines that use the default above — `rivet init` reminds on stderr.
pub(crate) const INIT_DECIMAL_REVIEW_MARKER: &str = "# REVIEW:";

/// Marker left where a delta mode needs a cursor and no timestamp column exists.
pub(crate) const INIT_CURSOR_REVIEW_MARKER: &str = "REVIEW: no timestamp column detected";

/// Marks an incremental export whose cursor does not move when a row is updated.
const INIT_INSERT_ONLY_MARKER: &str = "NOTE: insert-only cursor";

/// Marks a forced `chunked` export written as `full` because the table has no key to page by.
const INIT_NO_CHUNK_KEY_MARKER: &str = "NOTE: no chunk key";

fn init_default_decimal_yaml_line(col_name: &str) -> String {
    format!(
        "      {}: decimal({},{})  # REVIEW: DDL has no numeric(p,s); edit to the real decimal(p,s) or change the column type — values outside this bound may truncate or fail export.",
        yaml_quote_if_needed(col_name),
        INIT_UNBOUNDED_DECIMAL_DEFAULT_PRECISION,
        INIT_UNBOUNDED_DECIMAL_DEFAULT_SCALE,
    )
}

/// Whether `qualified` can be a `table:` shortcut at all.
fn table_shortcut_shape_ok(qualified: &str) -> bool {
    let parts: Vec<&str> = qualified.split('.').collect();
    parts.len() <= 2
        && parts.iter().all(|p| {
            !p.is_empty()
                && p.chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                && p.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        })
}

/// Can this table be a backfill RECIPE — read by `table:` on `source_type`?
fn recipe_readable(info: &TableInfo, source_type: SourceType) -> bool {
    let name = &info.table;
    table_shortcut_shape_ok(name) && unquoted_addresses_itself(name, source_type)
}

/// Does a CDC stream over `infos` on `source_type` take its baseline from batch recipes (`backfill: auto`)?
fn recipe_baseline_engine(infos: &[TableInfo], source_type: SourceType) -> bool {
    match crate::engines::of(source_type).init().cdc_baseline {
        CdcBaseline::Recipes => true,
        CdcBaseline::RecipesInPublic => infos.iter().all(TableInfo::found_by_its_bare_name),
        CdcBaseline::Snapshot => false,
    }
}

/// Does a CDC export of the only table `info` read its baseline through a paged recipe?
fn sole_table_recipe_baseline(
    info: &TableInfo,
    source_type: SourceType,
    qualified_table: &str,
) -> bool {
    recipe_baseline_engine(std::slice::from_ref(info), source_type)
        && recipe_readable(info, source_type)
        && recipe_mode(info) == "chunked"
        && qualified_table.rsplit('.').next() != Some("snapshot")
}

/// The read strategy a table's backfill RECIPE gets: paged when it can be, `full` otherwise.
fn recipe_mode(info: &TableInfo) -> &'static str {
    if info.keysettable_pk_column().is_some() || info.best_chunk_column().is_some() {
        "chunked"
    } else {
        "full"
    }
}

/// The `layout:` lines of a warehouse that compacts.
fn base_buffer_lines(compactable: bool, d: &mut ScaffoldDecisions) -> Vec<String> {
    if compactable {
        d.compacts = true;
        vec![
            "  # base_buffer: `<table>` is a physical table and `<table>__changes` a".to_string(),
            "  # disposable buffer `rivet compact` merges into it. Drop this key to keep"
                .to_string(),
            "  # a changelog plus a dedup view instead (no compaction, full scan per read)."
                .to_string(),
            "  layout: base_buffer".to_string(),
        ]
    } else {
        vec![
            "  # No export here takes deltas, so there is nothing to compact: each load"
                .to_string(),
            "  # OVERWRITES the table. Re-run init with `--mode incremental` (a cursor".to_string(),
            "  # column is required) for the base + buffer cycle `rivet compact` merges."
                .to_string(),
        ]
    }
}

/// The `layout:` lines on Snowflake, where `base_buffer` is the default and is not written.
fn snowflake_layout_lines(compactable: bool, d: &mut ScaffoldDecisions) -> Vec<String> {
    if compactable && d.cdc_without_baseline {
        return vec![
            "  # A CDC stream here names no baseline, so a base would start empty:".to_string(),
            "  # keep the change log and its current-state view instead.".to_string(),
            "  layout: log_view".to_string(),
        ];
    }
    if compactable {
        d.compacts = true;
        return vec![
            "  # layout: base_buffer is the default here: `<table>` is a physical table and"
                .to_string(),
            "  # `<table>__changes` a disposable buffer `rivet compact` merges into it. Write"
                .to_string(),
            "  # `layout: log_view` to keep a changelog plus a dedup view instead.".to_string(),
        ];
    }
    base_buffer_lines(false, d)
}

/// The comment that stands in for a `load:` block the config loader would refuse.
const NO_LOAD_BLOCK: &str = "# No `load:` block: ";

/// The `load:` block of a ClickHouse target.
fn clickhouse_load_lines(url: &str, database: &str, user: Option<&str>) -> Vec<String> {
    vec![
        String::new(),
        "# The warehouse half of the cycle: `rivet load` fills ClickHouse. A CDC table is".into(),
        "# a change log the engine collapses by key, read through the `<table>` view.".into(),
        "# Review every value below — they are guesses, not decisions.".into(),
        "load:".into(),
        "  target: clickhouse".into(),
        format!("  url: {}", yaml_quote_if_needed(url)),
        format!("  database: {}", yaml_quote_if_needed(database)),
        format!(
            "  user: {}",
            yaml_quote_if_needed(user.unwrap_or("default"))
        ),
        "  password_env: CLICKHOUSE_PASSWORD".into(),
        "  pk: auto  # the source primary key `rivet run` recorded".into(),
        "  cluster_by: auto".into(),
        "  cleanup_source: true".into(),
    ]
}

/// The `load:` block of a Snowflake target.
fn snowflake_load_lines(
    sf: &crate::init::InitSnowflakeTarget,
    compactable: bool,
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    let mut lines = vec![
        String::new(),
        "# The warehouse half of the cycle: `rivet load` COPYs into Snowflake from a GCS".into(),
        "# external stage, `rivet compact` merges.".into(),
        "# Review every value below — they are guesses, not decisions.".into(),
        "load:".into(),
        "  target: snowflake".into(),
        format!("  account: {}", yaml_quote_if_needed(&sf.account)),
        format!("  user: {}", yaml_quote_if_needed(&sf.user)),
        format!(
            "  private_key_path: {}  # unencrypted PKCS#8; its public key is registered on the user",
            yaml_quote_if_needed(&sf.private_key_path)
        ),
        match &sf.role {
            Some(role) => format!("  role: {}", yaml_quote_if_needed(role)),
            None => "  # role: MY_ROLE  # omitted: the user's default role".into(),
        },
        format!("  warehouse: {}", yaml_quote_if_needed(&sf.warehouse)),
        format!("  database: {}", yaml_quote_if_needed(&sf.database)),
        format!("  schema: {}", yaml_quote_if_needed(&sf.schema)),
        format!(
            "  storage_integration: {}  # pre-created; must grant Snowflake read on the bucket",
            yaml_quote_if_needed(&sf.storage_integration)
        ),
        "  pk: auto  # the source primary key `rivet run` recorded".into(),
        "  cluster_by: auto".into(),
    ];
    lines.extend(snowflake_layout_lines(compactable, d));
    lines.push("  cleanup_source: true".into());
    lines
}

/// `recipe` (a stream's baseline recipe) emits the `table:` shortcut whatever the engine's default form, and no `load:` block.
fn load_block_lines(
    dest: &InitYamlDestination,
    compactable: bool,
    cdc_source: Option<crate::config::SourceType>,
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    let refused = |target| {
        cdc_source
            .and_then(|s| s.refusal(crate::config::capability::Capability::CdcLoad(target)))
            .map(|r| {
                vec![
                    String::new(),
                    format!("{NO_LOAD_BLOCK}{}.", r.why),
                    "# `rivet run` still captures every table to Parquet under its `destination:`."
                        .to_string(),
                ]
            })
    };
    if let (Some(url), Some(database)) = (
        dest.clickhouse_url
            .as_ref()
            .map(crate::secret::Secret::expose),
        dest.clickhouse_database.as_deref(),
    ) {
        if let Some(lines) = refused(LoadTargetKind::Clickhouse) {
            d.load_refused = true;
            return lines;
        }
        d.has_load = true;
        return clickhouse_load_lines(url, database, dest.clickhouse_user.as_deref());
    }
    if let Some(sf) = &dest.snowflake {
        if let Some(lines) = refused(LoadTargetKind::Snowflake) {
            d.load_refused = true;
            return lines;
        }
        d.has_load = true;
        return snowflake_load_lines(sf, compactable, d);
    }
    let (Some(project), Some(dataset)) = (
        dest.bigquery_project.as_deref(),
        dest.bigquery_dataset.as_deref(),
    ) else {
        return Vec::new();
    };
    if let Some(lines) = refused(LoadTargetKind::Bigquery) {
        d.load_refused = true;
        return lines;
    }
    d.has_load = true;
    let mut lines: Vec<String> = vec![
        String::new(),
        "# The warehouse half of the cycle: `rivet load` fills it, `rivet compact` merges.".into(),
        "# Review every value below — they are guesses from the catalog, not decisions.".into(),
        "load:".into(),
        "  target: bigquery".into(),
        format!("  project: {project}"),
        format!("  dataset: {dataset}"),
        "  pk: auto  # the source primary key `rivet run` recorded".into(),
        "  cluster_by: auto".into(),
    ];
    lines.extend(base_buffer_lines(compactable, d));
    lines.push("  cleanup_source: true".to_string());
    lines
}

/// The relation name an export of `info` addresses on `source_type`.
fn qualified_table_of(info: &TableInfo, source_type: SourceType) -> String {
    if info.found_by_its_bare_name()
        || !crate::engines::of(source_type).init().relation_names_schema
    {
        info.table.clone()
    } else {
        format!("{}.{}", info.schema, info.table)
    }
}

/// Whether `info` can be exported through the `table:` shortcut on `source_type`, which keyset requires.
pub(crate) fn table_form_ok(info: &TableInfo, source_type: SourceType) -> bool {
    let qualified = qualified_table_of(info, source_type);
    let shape_ok = table_shortcut_shape_ok(&qualified);
    shape_ok && unquoted_addresses_itself(&qualified, source_type)
}

/// Whether `name` written UNQUOTED resolves to the catalog name itself on `source_type` (PG folds lower, Oracle upper).
fn unquoted_addresses_itself(name: &str, source_type: SourceType) -> bool {
    match crate::engines::of(source_type).init().unquoted {
        Unquoted::FoldsLower => is_simple_pg_ident(name),
        Unquoted::FoldsUpper => name == name.to_uppercase(),
        Unquoted::AsWritten => true,
    }
}

/// Whether a `chunked` export of `info` has no key to page by, given whether keyset's `table:` form is available.
pub(crate) fn chunk_key_missing(info: &TableInfo, keyset_form: bool) -> bool {
    info.best_chunk_column().is_none() && !(keyset_form && info.keysettable_pk_column().is_some())
}

/// How a chunked export cuts its table.
fn chunked_lines(info: &TableInfo, source_type: SourceType, is_keyset: bool) -> Vec<String> {
    let chunk_size = info.suggest_chunk_size();
    if let Some(pk) = info.keysettable_pk_column().filter(|_| is_keyset) {
        return keyset_lines(pk, chunk_size);
    }
    let mut lines = Vec::new();
    if let Some(chunk_col) = info.best_chunk_column() {
        lines.push(format!(
            "    chunk_column: {}",
            yaml_quote_if_needed(chunk_col)
        ));
    }
    lines.push(format!("    chunk_size: {chunk_size}"));
    lines.push(
        "    chunk_checkpoint: true  # record per-chunk progress so `rivet run --resume` can finish a crashed run"
            .to_string(),
    );
    lines.extend(parallel_lines(info, source_type));
    lines
}

/// The row groups of a large export, and the two columns rivet adds.
fn parquet_lines(info: &TableInfo, mode: &str) -> Vec<String> {
    let mut lines = Vec::new();
    if mode == "chunked" || info.row_estimate > 100_000 {
        lines.push("    parquet:".to_string());
        lines.push("      row_group_strategy: auto".to_string());
        lines.push(format!(
            "      target_row_group_mb: {}",
            suggest_row_group_mb(info)
        ));
    }

    lines.push(
        "    meta_columns:  # adds 2 columns to the output (drop this block to omit them)"
            .to_string(),
    );
    lines.push(
        "      exported_at: true  # _rivet_exported_at: when the row was exported".to_string(),
    );
    lines.push(
        "      row_hash: true  # _rivet_row_hash: per-row hash for change detection".to_string(),
    );
    lines
}

#[allow(clippy::too_many_arguments)]
fn export_block_lines(
    info: &TableInfo,
    source_type: SourceType,
    dest: &InitYamlDestination,
    mode_override: Option<&str>,
    recipe: bool,
    sole_table: bool,
    ordinal: usize,
    ident: Option<&str>,
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    let mode = mode_override.unwrap_or_else(|| info.suggest_mode());
    let columns: Vec<&str> = info.columns.iter().map(|c| c.name.as_str()).collect();
    let col_list = columns
        .iter()
        .map(|c| quote_ident(c, source_type))
        .collect::<Vec<_>>()
        .join(", ");
    let qualified_table = qualified_table_of(info, source_type);

    if mode == "cdc" {
        return cdc_block_lines(
            info,
            source_type,
            dest,
            &qualified_table,
            sole_table,
            (ordinal, ident),
            d,
        );
    }

    let mut lines = vec![format!("  - name: {}", yaml_quote_if_needed(&info.table))];
    let table_form_safe = table_form_ok(info, source_type) || recipe;
    let is_keyset = mode == "chunked" && info.single_pk_column().is_some() && table_form_safe;
    let no_chunk_key = mode == "chunked" && chunk_key_missing(info, table_form_safe);
    let mode = if no_chunk_key { "full" } else { mode };
    let answers = crate::engines::of(source_type).init();
    if answers.table_only && !table_form_safe {
        return vec![skip_ungated_name(d, info, source_type)];
    }
    let table_form = recipe
        || table_form_safe && (is_keyset || (mode == "full" && answers.full_reads_table))
        || answers.table_only;
    if table_form {
        lines.push(format!(
            "    table: {}",
            yaml_quote_if_needed(&qualified_table)
        ));
    } else {
        lines.extend(export_query_lines(
            &col_list,
            &quote_relation(info, source_type),
        ));
    }
    if no_chunk_key {
        d.no_chunk_key.push(info.table.clone());
        lines.push(format!(
            "    # {INIT_NO_CHUNK_KEY_MARKER} — chunked needs an integer column or a keysettable \
             primary key, and this table has neither; written as a full scan"
        ));
    } else {
        lines.push(format!(
            "    # {}",
            one_line_comment(&info.mode_rationale(mode))
        ));
    }
    if mode == "incremental" {
        d.has_delta = true;
    }
    lines.push(format!("    mode: {mode}"));

    match mode {
        "chunked" => {
            lines.extend(chunked_lines(info, source_type, is_keyset));
        }
        "incremental" => lines.extend(cursor_lines(info, d)),
        "time_window" => {
            lines.extend(window_lines(info, d));
        }
        _ => {}
    }

    lines.push("    format: parquet".to_string());

    lines.extend(parquet_lines(info, mode));
    lines.extend(destination_scaffold(info, source_type, dest, mode));

    lines.extend(decimal_override_lines(info));

    lines.extend(load_lines(
        info,
        dest,
        mode == "incremental" && !table_form,
        recipe,
    ));

    lines
}

/// The lines of the `mode: cdc` export of a table, after its baseline export when it is the only table.
fn cdc_block_lines(
    info: &TableInfo,
    source_type: SourceType,
    dest: &InitYamlDestination,
    qualified_table: &str,
    sole_table: bool,
    (ordinal, ident): (usize, Option<&str>),
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    if let Some(why) = info.cdc_unmineable.as_deref() {
        return vec![skip_line(d, "", &info.table, &one_line_comment(why))];
    }
    if !table_shortcut_shape_ok(qualified_table) {
        return vec![skip_ungated_name(d, info, source_type)];
    }
    let ident = ident.map_or_else(|| cdc_ident(&info.table), str::to_string);
    let backfill = sole_table && sole_table_recipe_baseline(info, source_type, qualified_table);
    let mut lines = if backfill {
        export_block_lines(
            info,
            source_type,
            dest,
            Some(recipe_mode(info)),
            true,
            false,
            0,
            None,
            d,
        )
    } else {
        Vec::new()
    };
    lines.extend(cdc_export_lines(
        info,
        source_type,
        dest,
        qualified_table,
        (ordinal, &ident),
        backfill,
        d,
    ));
    lines
}

/// The lines of a keyset export over `pk`.
fn keyset_lines(pk: &str, chunk_size: u64) -> Vec<String> {
    let mut lines = Vec::new();
    lines.push(format!(
        "    chunk_by_key: {}  # keyset (seek) — pages by ROWS, immune to sparse/huge/gappy keys",
        yaml_quote_if_needed(pk)
    ));
    lines.push(format!("    chunk_size: {chunk_size}"));
    lines.push(
        "    chunk_checkpoint: true  # crash-recovery: a crashed run resumes from the last committed key on the next run (a clean re-run still does a full pass — never skips rows)"
            .to_string(),
    );
    lines.push(
        "    # keyset_incremental: true  # append-only ONLY — a clean re-run pulls just NEW keys (skips already-exported). Silently misses updates on a mutable table; use `mode: incremental` there"
            .to_string(),
    );
    lines.push(
        "    # keyset is sequential; for a DENSE key where you want parallel workers, use `chunk_column: <key>` + `chunk_size` instead"
            .to_string(),
    );
    lines
}

/// How many workers read the chunks, with what that costs in memory.
fn parallel_lines(info: &TableInfo, source_type: SourceType) -> Vec<String> {
    let mut lines = Vec::new();
    let parallel = suggest_parallel(info.row_estimate, info.avg_row_bytes(), source_type);
    if parallel.workers > 1 {
        if let Some(b) = info.avg_row_bytes() {
            lines.push(format!(
                "    # est. peak RSS ≈ {} MB ({} workers × ~{} MB/worker @ ~{} B/row); lower `parallel` to spend less memory",
                estimate_peak_rss_mb(parallel.workers, b),
                parallel.workers,
                per_worker_rss_mb(b),
                b,
            ));
        }
        lines.push(format!("    parallel: {}", parallel.workers));
    } else if parallel.wide_mysql_single {
        lines.push(
            "    # parallel: 1 (wide rows on MySQL: single scan is faster than chunks)".to_string(),
        );
    }
    lines
}

/// The cursor of an incremental export.
fn cursor_lines(info: &TableInfo, d: &mut ScaffoldDecisions) -> Vec<String> {
    let mut lines = Vec::new();
    match info.chosen_cursor_column() {
        Some(cursor) => {
            lines.push(format!(
                "    cursor_column: {}",
                yaml_quote_if_needed(&cursor)
            ));
            if !crate::init::is_mutation_stamp(&cursor) {
                d.insert_only.push(info.table.clone());
                lines.push(format!(
                    "    # {INIT_INSERT_ONLY_MARKER} — '{}' does not change when a row \
                 is updated, so updates to existing rows are never captured",
                    one_line_comment(&cursor)
                ));
            }
            if let Some(fb) = crate::init::candidates::suggest_cursor_fallback(info) {
                lines.push("    incremental_cursor_mode: coalesce".to_string());
                lines.push(format!(
                    "    cursor_fallback_column: {}",
                    yaml_quote_if_needed(&fb)
                ));
            }
        }
        None => {
            d.needs_cursor.push(info.table.clone());
            lines.push(format!(
                "    # {INIT_CURSOR_REVIEW_MARKER} — set cursor_column: <col> manually"
            ));
        }
    }
    lines
}

/// The time column and window of a time-window export.
fn window_lines(info: &TableInfo, d: &mut ScaffoldDecisions) -> Vec<String> {
    let mut lines = Vec::new();
    match info.chosen_time_column() {
        Some(ts) => lines.push(format!("    time_column: {}", yaml_quote_if_needed(&ts))),
        None => {
            d.needs_cursor.push(info.table.clone());
            lines.push(format!(
                "    # {INIT_CURSOR_REVIEW_MARKER} — set time_column: <col> manually"
            ));
        }
    }
    lines.push(
        "    days_window: 7  # export the last N days on each run (half-open window; tune to your retention)"
            .to_string(),
    );
    lines
}

/// The `load:` block of an export: its key and its partition.
fn load_lines(
    info: &TableInfo,
    dest: &InitYamlDestination,
    keyed: bool,
    recipe: bool,
) -> Vec<String> {
    let mut lines = Vec::new();
    let key: Vec<String> = info
        .source_key()
        .into_iter()
        .filter(|_| keyed && dest.partition_guess().is_some())
        .map(yaml_quote_if_needed)
        .collect();
    let guess = dest.partition_guess().filter(|_| !recipe);
    let pick = guess.map(|g| (g, PartitionPick::of(info)));
    lines.extend(
        pick.iter()
            .filter_map(|(g, p)| p.note(*g))
            .map(|n| format!("    # {}", one_line_comment(&n))),
    );
    let partition = pick.and_then(|(g, p)| Some((g, p.column?)));
    if !key.is_empty() || partition.is_some() {
        lines.push("    load:".to_string());
    }
    if !key.is_empty() {
        lines.push(format!(
            "      pk: [{}]  # the source primary key init read; `rivet run` records none for a `query:` export",
            key.join(", ")
        ));
    }
    if let Some((guess, col)) = partition {
        lines.push(format!(
            "      partition: {{ column: {}, granularity: {} }}  # {}",
            yaml_quote_if_needed(col),
            guess.granularity.as_str(),
            guess.why
        ));
    }
    lines
}

/// The `mode: cdc` export block: `table:` + the `cdc:` knobs (engine-specific stream params, with the source prerequisite as an inline comment) + destination.
fn cdc_export_lines(
    info: &TableInfo,
    source_type: SourceType,
    dest: &InitYamlDestination,
    qualified_table: &str,
    (ordinal, ident): (usize, &str),
    backfill: bool,
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    d.has_delta = true;
    let mut lines = vec![
        format!(
            "  - name: {}",
            yaml_quote_if_needed(&format!(
                "{}{}",
                info.table,
                seeded!("init-cdc-shares-batch-name", "", CDC_NAME_SUFFIX)
            ))
        ),
        "    # change data capture — reads the transaction log (grants: docs/reference/cdc.md)"
            .to_string(),
        format!("    table: {}", yaml_quote_if_needed(qualified_table)),
        "    mode: cdc".to_string(),
        "    format: parquet".to_string(),
        "    cdc:".to_string(),
        format!(
            "      checkpoint: ./cdc/{}.ckpt  # resume position; keep it (semantics of \
omitting differ per engine — see cdc.md)",
            stemmed(dest.cdc_name_stem.as_deref(), ident)
        ),
        BOUNDED_DRAIN_LINE.to_string(),
    ];
    lines.push(
        if backfill {
            d.has_baseline = true;
            "      backfill: auto  # baseline through the batch export above (paged by its key), after the anchor — no gap"
        } else if qualified_table.rsplit('.').next() == Some("snapshot") {
            d.cdc_without_baseline = true;
            "      # no baseline: a table named `snapshot` collides with the baseline's `snapshot/` sub-prefix — capture-only"
        } else {
            d.has_baseline = true;
            "      initial: snapshot  # first run: anchor, then read the whole table as the baseline; later runs take only changes"
        }
        .to_string(),
    );
    match crate::engines::of(source_type).init().cdc_stream {
        CdcStream::ServerId => lines.push(format!(
            "      server_id: {}  # unique replica id{}; source needs binlog_format=ROW + REPLICATION SLAVE and REPLICATION CLIENT grants",
            server_id(dest.cdc_name_stem.as_deref(), ordinal),
            per_cluster_note(dest)
        )),
        CdcStream::Slot => lines.push(format!(
            "      slot: {}  # logical slot (auto-created){}; source needs wal_level=logical + a REPLICATION role",
            slot_name(dest.cdc_name_stem.as_deref(), ident),
            per_cluster_note(dest)
        )),
        CdcStream::CaptureInstance => lines.push(match seeded!(
            "init-capture-instance-derived",
            &None::<String>,
            &info.cdc_capture_instance
        ) {
            Some(ci) => format!(
                "      capture_instance: {}  # the instance cdc.change_tables holds for this table; needs SQL Server Agent",
                yaml_quote_if_needed(ci)
            ),
            None => format!(
                "      capture_instance: {schema}_{table}  # CDC is not enabled on this table yet: EXEC sys.sp_cdc_enable_table @source_schema = N'{schema}', @source_name = N'{table}', @role_name = NULL, @capture_instance = N'{schema}_{table}'; needs SQL Server Agent",
                schema = info.schema,
                table = info.table
            ),
        }),
        CdcStream::LogMiner => lines.push(format!(
            "      # LogMiner: the table needs ALTER TABLE {qualified_table} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS; the user is a common C## user"
        )),
        CdcStream::ChangeStream => {}
    }
    lines.extend(destination_scaffold(info, source_type, dest, "cdc"));
    lines.extend(decimal_override_lines(info));
    lines
}

/// The `decimal(p,s)` that holds every value of a declared `numeric(p,s)`, or none when the declared type needs more digits than one has.
fn decimal_holding(precision: u32, scale: i32) -> Option<String> {
    let fits = |p: u32, s: u32, most: u32| (p <= most).then(|| format!("decimal({p},{s})"));
    if seeded!("init-decimal-as-declared", true, false) {
        return Some(format!("decimal({precision},{scale})"));
    }
    match u32::try_from(scale) {
        Ok(s) if s <= precision => fits(precision, s, 76),
        Ok(s) => fits(s, s, 38),
        Err(_) => fits(precision + scale.unsigned_abs(), 0, 38),
    }
}

/// `columns:` overrides for NUMERIC/DECIMAL columns so the export doesn't fail with "precision/scale unavailable"; a declared type no decimal holds gets none and is exported as text.
fn decimal_override_lines(info: &TableInfo) -> Vec<String> {
    let mut lines: Vec<String> = info
        .columns
        .iter()
        .filter(|c| is_decimal_type(&c.data_type))
        .filter_map(|col| match (col.numeric_precision, col.numeric_scale) {
            (Some(p), Some(s)) => decimal_holding(p, s).map(|decimal| {
                format!(
                    "      {}: {decimal}",
                    seeded!(
                        "init-column-key-unquoted",
                        col.name.clone(),
                        yaml_quote_if_needed(&col.name)
                    )
                )
            }),
            _ => Some(init_default_decimal_yaml_line(&col.name)),
        })
        .collect();
    if !lines.is_empty() {
        lines.insert(0, "    columns:".to_string());
    }
    lines
}

/// One consolidated `mode: cdc` export over MANY tables through a single stream.
fn cdc_multiplex_export_lines(
    infos: &[TableInfo],
    source_type: SourceType,
    dest: &InitYamlDestination,
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    d.has_delta = true;
    d.has_baseline = true;
    let schema = infos.first().map_or("", |i| i.schema.as_str());
    let name = if schema.is_empty() {
        "cdc".to_string()
    } else {
        format!("{}_cdc", cdc_ident(schema))
    };
    let table_list = infos
        .iter()
        .map(|i| yaml_quote_if_needed(&i.table))
        .collect::<Vec<_>>()
        .join(", ");
    let mut lines = vec![
        format!("  - name: {}", yaml_quote_if_needed(&name)),
        "    # CDC over ALL tables through ONE stream (grants: docs/reference/cdc.md)".to_string(),
        format!("    tables: [{table_list}]"),
        "    mode: cdc".to_string(),
        "    format: parquet".to_string(),
        "    cdc:".to_string(),
        "      backfill: auto  # baseline through the batch exports above (a table's recipe = the export reading it), after the anchor — no gap"
            .to_string(),
        BOUNDED_DRAIN_LINE.to_string(),
    ];
    match crate::engines::of(source_type).init().cdc_stream {
        CdcStream::ServerId => {
            lines.push(format!(
                "      checkpoint: ./cdc/{}.ckpt  # one resume position for the whole stream",
                stemmed(dest.cdc_name_stem.as_deref(), &name)
            ));
            lines.push(format!(
                "      server_id: {}  # ONE replica id for the stream{}; source needs binlog_format=ROW + REPLICATION SLAVE and REPLICATION CLIENT grants",
                server_id(dest.cdc_name_stem.as_deref(), 0),
                per_cluster_note(dest)
            ));
        }
        CdcStream::Slot => lines.push(format!(
            "      slot: {}  # ONE logical slot for the whole stream{}; source needs wal_level=logical + a REPLICATION role",
            slot_name(dest.cdc_name_stem.as_deref(), &name),
            per_cluster_note(dest)
        )),
        CdcStream::LogMiner => lines.push(format!(
            "      checkpoint: ./cdc/{}.ckpt  # one resume position for the whole stream; every table needs ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
            stemmed(dest.cdc_name_stem.as_deref(), &name)
        )),
        CdcStream::CaptureInstance | CdcStream::ChangeStream => {}
    }
    lines.extend(cdc_multiplex_destination(dest));
    lines.extend(cdc_multiplex_column_lines(infos));
    lines.extend(cdc_multiplex_load_lines(infos, dest));
    lines
}

/// The per-table partition guesses, where the LOAD reads them for a stream: its `load.tables.<name>` blocks.
fn cdc_multiplex_load_lines(infos: &[TableInfo], dest: &InitYamlDestination) -> Vec<String> {
    let Some(guess) = dest.partition_guess() else {
        return Vec::new();
    };
    let guesses: Vec<String> = infos
        .iter()
        .filter_map(|i| {
            PartitionPick::of(i).column.map(|col| {
                format!(
                    "        {}: {{ partition: {{ column: {}, granularity: {} }} }}",
                    yaml_quote_if_needed(&i.table),
                    yaml_quote_if_needed(col),
                    guess.granularity.as_str()
                )
            })
        })
        .collect();
    if guesses.is_empty() {
        return Vec::new();
    }
    let mut lines = vec![
        "    load:".to_string(),
        format!(
            "      # Each table's warehouse partition, guessed from its own columns — {}",
            guess.why
        ),
        "      tables:".to_string(),
    ];
    lines.extend(guesses);
    lines
}

/// Destination for the multiplex: a BASE prefix (no per-table segment).
fn cdc_multiplex_destination(dest: &InitYamlDestination) -> Vec<String> {
    if let Some(v) = bucket_destination(dest, &stem_dir(dest.cdc_name_stem.as_deref(), "cdc/")) {
        v
    } else {
        vec![
            "    destination:".to_string(),
            "      type: local".to_string(),
            format!(
                "      # each table lands under ./output/{}<table>/ (manifest.json + _SUCCESS per table)",
                stem_dir(dest.cdc_name_stem.as_deref(), "cdc/")
            ),
            format!(
                "      path: {}",
                yaml_quote_if_needed(&format!(
                    "./output/{}",
                    stem_dir(dest.cdc_name_stem.as_deref(), "cdc/")
                ))
            ),
        ]
    }
}

/// `columns:` overrides for the multiplex — decimal columns across ALL tables, keyed by qualified `"<table>.<column>"` so a same-named column in two tables never collides (a bare key would apply to every table that has it).
fn cdc_multiplex_column_lines(infos: &[TableInfo]) -> Vec<String> {
    let mut body = Vec::new();
    for info in infos {
        for col in info
            .columns
            .iter()
            .filter(|c| is_decimal_type(&c.data_type))
        {
            let key = yaml_double_quote(&format!("{}.{}", info.table, col.name));
            match (col.numeric_precision, col.numeric_scale) {
                (Some(p), Some(s)) => {
                    body.extend(decimal_holding(p, s).map(|d| format!("      {key}: {d}")))
                }
                _ => body.push(format!(
                    "      {key}: decimal({},{})  {INIT_DECIMAL_REVIEW_MARKER} DDL has no numeric(p,s); edit to the real decimal(p,s).",
                    INIT_UNBOUNDED_DECIMAL_DEFAULT_PRECISION, INIT_UNBOUNDED_DECIMAL_DEFAULT_SCALE
                )),
            }
        }
    }
    let mut lines = Vec::new();
    if !body.is_empty() {
        lines.push("    columns:".to_string());
        lines.extend(body);
    }
    lines
}

/// Per-table CDC identifiers, suffixed with a hash of the raw name only where two sanitise to one (case-insensitively).
fn unique_cdc_idents(names: &[&str]) -> Vec<String> {
    let base: Vec<String> = names.iter().map(|n| cdc_ident(n)).collect();
    base.iter()
        .zip(names)
        .map(|(b, raw)| {
            let key = b.to_lowercase();
            #[expect(clippy::as_conversions)]
            if base.iter().filter(|o| o.to_lowercase() == key).count() > 1 {
                format!(
                    "{b}_{:08x}",
                    xxhash_rust::xxh3::xxh3_64(raw.as_bytes()) as u32
                )
            } else {
                b.clone()
            }
        })
        .collect()
}

/// The longest name PostgreSQL keeps for a replication slot.
const SLOT_NAME_MAX: usize = 63;

/// The first `server_id` a scaffold named from an `-o` stem can take.
const SERVER_ID_BASE: u32 = 1_000_000;

/// How many `server_id` values a stem can hash to.
const SERVER_ID_SPAN: u32 = 1_000_000;

/// The default `server_id` of a scaffold without an `-o` stem (stdout).
const SERVER_ID_DEFAULT: u32 = 4271;

/// The `[a-z0-9_]` stem of an output file name (`-o staging.yaml` -> `staging`); `None` when nothing is left.
pub(super) fn output_stem(path: &str) -> Option<String> {
    let file = std::path::Path::new(path).file_stem()?.to_str()?;
    let stem: String = file
        .chars()
        .map(|c| c.to_ascii_lowercase())
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    let stem = stem.trim_matches('_').to_string();
    (!stem.is_empty()).then_some(stem)
}

/// The PostgreSQL slot for `ident`: `rivet_<stem>_<ident>`, or `rivet_<ident>` without a stem, lowercase and cut to [`SLOT_NAME_MAX`] bytes (every byte is ASCII after sanitising).
fn slot_name(stem: Option<&str>, ident: &str) -> String {
    let ident = cdc_ident(ident).to_lowercase();
    let name = match stem {
        Some(s) => format!("rivet_{s}_{ident}"),
        None => format!("rivet_{ident}"),
    };
    name.chars().take(SLOT_NAME_MAX).collect()
}

/// The MySQL `server_id` of the `ordinal`-th CDC export.
fn server_id(stem: Option<&str>, ordinal: usize) -> u32 {
    let first = match stem {
        #[expect(clippy::as_conversions)]
        Some(s) => {
            SERVER_ID_BASE
                + (xxhash_rust::xxh3::xxh3_64(s.as_bytes()) % u64::from(SERVER_ID_SPAN)) as u32
        }
        None => SERVER_ID_DEFAULT,
    };
    first + to_u32(ordinal)
}

/// `, <ONE_PER_CLUSTER>` for a scaffold without an `-o` stem, else nothing.
fn per_cluster_note(dest: &InitYamlDestination) -> String {
    if dest.cdc_name_stem.is_some() {
        String::new()
    } else {
        format!(", {ONE_PER_CLUSTER}")
    }
}

/// The comment beside a slot or `server_id` the scaffold wrote without an `-o` stem.
const ONE_PER_CLUSTER: &str = "one per cluster: a second config on this server needs its own";

/// Sanitise a table name into a plain identifier for a checkpoint filename / PostgreSQL slot name (`[A-Za-z0-9_]`).
fn cdc_ident(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn destination_scaffold(
    info: &TableInfo,
    source_type: SourceType,
    dest: &InitYamlDestination,
    mode: &str,
) -> Vec<String> {
    let stem = dest.cdc_name_stem.as_deref();
    if let Some(v) = bucket_destination(dest, &table_export_prefix(info, source_type, mode, stem)) {
        v
    } else {
        let path = yaml_quote_if_needed(&format!(
            "./output/{}",
            export_dir(info, source_type, mode, stem)
        ));
        vec![
            "    destination:".to_string(),
            "      type: local".to_string(),
            "      # rivet also writes manifest.json + _SUCCESS here (its metadata)".to_string(),
            format!("      path: {path}"),
        ]
    }
}

/// The `destination:` block of a bucket scaffold (`--gcs-bucket`, `--s3-bucket`, `--azure-container`) under `prefix`, or `None` for a local one.
fn bucket_destination(dest: &InitYamlDestination, prefix: &str) -> Option<Vec<String>> {
    let head = |kind: &str, bucket: &str| {
        vec![
            "    destination:".to_string(),
            format!("      type: {kind}"),
            format!("      bucket: {}", yaml_quote_if_needed(bucket)),
            format!("      prefix: {}", yaml_quote_if_needed(prefix)),
        ]
    };
    if let Some(bucket) = &dest.gcs_bucket {
        let mut v = head("gcs", bucket);
        if let Some(p) = &dest.gcs_credentials_file {
            v.push(format!(
                "      credentials_file: {}",
                yaml_quote_if_needed(p)
            ));
        }
        Some(v)
    } else if let Some(bucket) = &dest.s3_bucket {
        let mut v = head("s3", bucket);
        if let Some(r) = &dest.s3_region {
            v.push(format!("      region: {}", yaml_quote_if_needed(r)));
        }
        Some(v)
    } else if let Some(az) = &dest.azure {
        let mut v = head("azure", &az.container);
        v.push(format!(
            "      account_name: {}",
            yaml_quote_if_needed(&az.account)
        ));
        v.push(format!("      account_key_env: {AZURE_KEY_ENV}"));
        v.push("      # or `sas_token_env: <VAR>` in its place, for a SAS token".to_string());
        if let Some(e) = &az.endpoint {
            v.push(format!("      endpoint: {}", yaml_quote_if_needed(e)));
        }
        Some(v)
    } else {
        None
    }
}

/// The env var an Azure scaffold names for the account key: the one the `az` CLI reads.
pub(crate) const AZURE_KEY_ENV: &str = "AZURE_STORAGE_KEY";

/// Suggest `target_row_group_mb` based on column shape.
fn suggest_row_group_mb(info: &TableInfo) -> u64 {
    let wide_cols = info.columns.iter().filter(|c| {
        matches!(
            c.data_type.to_ascii_lowercase().as_str(),
            "text" | "varchar" | "character varying" | "jsonb" | "json" | "bytea"
        )
    });
    if wide_cols.count() >= 5 { 64 } else { 128 }
}

/// Suggested worker count — cost- *and* engine-aware (see `docs/bench/reports/REPORT_full_vs_parallel.md`).
pub(crate) fn suggest_parallel(
    rows: i64,
    avg_row_bytes: Option<i64>,
    source_type: SourceType,
) -> ParallelChoice {
    /// At/above this width a row is "wide" for the contention trade-off.
    const WIDE_BYTES: i64 = 1024;
    if crate::engines::of(source_type).init().wide_rows_one_worker
        && avg_row_bytes.is_some_and(|b| b >= WIDE_BYTES)
    {
        return ParallelChoice {
            workers: 1,
            wide_mysql_single: true,
        };
    }
    let by_rows = match rows {
        r if r < 500_000 => 1,
        _ => 2,
    };
    let workers = match avg_row_bytes {
        Some(b) => memory_capped_parallel(by_rows, b, DEFAULT_MEM_BUDGET_MB),
        None => by_rows,
    };
    ParallelChoice {
        workers,
        wide_mysql_single: false,
    }
}

/// The worker count `suggest_parallel` picked, *and why*.
pub(crate) struct ParallelChoice {
    pub(crate) workers: usize,
    /// Held at 1 because wide MySQL rows make a single scan beat chunked.
    wide_mysql_single: bool,
}

/// Largest worker count whose predicted peak RSS stays within `budget_mb` (never below 1).
fn memory_capped_parallel(suggested: usize, avg_row_bytes: i64, budget_mb: u64) -> usize {
    const PROCESS_BASE_MB: u64 = 16;
    let per_worker = per_worker_rss_mb(avg_row_bytes).max(1);
    #[expect(clippy::as_conversions)]
    let max_by_mem =
        ((budget_mb.max(PROCESS_BASE_MB) - PROCESS_BASE_MB) / per_worker).max(1) as usize;
    suggested.min(max_by_mem)
}

#[cfg(test)]
mod tests {
    /// Round-7 HIGH: a catalog name that is not its own lowercase fold must NEVER become an unquoted `table:`/`FROM` (PG folds it to the OTHER table, silently exporting wrong rows with every check green).
    #[test]
    fn a_mixed_case_name_is_not_a_simple_ident_and_quotes_per_engine() {
        assert!(is_simple_pg_ident("public.orders"));
        assert!(!is_simple_pg_ident("public.CaseTwin"));
        assert!(!is_simple_pg_ident("Orders"));
        let rel = |schema: &str, table: &str, st: SourceType| {
            let info = TableInfo {
                cdc_capture_instance: None,
                hidden: false,
                cdc_unmineable: None,
                density: None,
                schema: schema.into(),
                table: table.into(),
                row_estimate: 0,
                total_bytes: None,
                columns: vec![],
            };
            quote_relation(&info, st)
        };
        assert_eq!(
            rel("sales", "CaseTwin", SourceType::Postgres),
            "\"sales\".\"CaseTwin\""
        );
        assert_eq!(
            rel("public", "CaseTwin", SourceType::Postgres),
            "\"CaseTwin\""
        );
        assert_eq!(rel("dbo", "Order", SourceType::Mssql), "[dbo].[Order]");
        assert_eq!(
            rel("shop", "a.t", SourceType::Mysql),
            "`a.t`",
            "a MySQL table is addressed bare, and its own dot stays inside the quotes"
        );
        assert_eq!(rel("dbo", "dot.t", SourceType::Mssql), "[dbo].[dot.t]");
    }

    use super::*;

    #[test]
    fn wrap_long_standalone_comment_by_words() {
        let yaml = "exports:\n    # auto: this is a very long generated comment that goes well beyond one hundred columns so it has to wrap onto several lines\n    mode: full\n";
        let out = wrap_comments(yaml);
        for l in out.lines() {
            assert!(l.chars().count() <= COMMENT_WRAP_WIDTH, "over width: {l:?}");
        }
        assert!(
            out.starts_with("exports:\n    # auto: "),
            "first comment line kept"
        );
        assert!(
            out.contains("\n    # "),
            "continuation comment at the same indent"
        );
        assert!(out.contains("    mode: full\n"), "value line untouched");
    }

    #[test]
    fn wrap_leaves_quoted_value_with_hash_untouched() {
        let long = "x".repeat(140);
        let yaml = format!("    query: \"SELECT '{long}' -- not # a real comment\"\n");
        assert_eq!(
            wrap_comments(&yaml),
            yaml,
            "a quoted scalar containing # must stay byte-identical"
        );
    }

    #[test]
    fn wrap_long_inline_comment_continues_below() {
        let yaml = "    chunk_checkpoint: true  # record per-chunk progress so the resume command can finish a crashed run without redoing work\n";
        let out = wrap_comments(yaml);
        for l in out.lines() {
            assert!(l.chars().count() <= COMMENT_WRAP_WIDTH, "over width: {l:?}");
        }
        assert!(
            out.starts_with("    chunk_checkpoint: true  # "),
            "value + first comment chunk stay inline"
        );
        assert!(
            out.contains("\n    # "),
            "continuation comment at line indent"
        );
    }

    #[test]
    fn wrap_leaves_short_comment_untouched() {
        let yaml = "    mode: full  # full table scan\n";
        assert_eq!(wrap_comments(yaml), yaml);
    }

    #[test]
    fn wrap_leaves_a_folded_query_body_and_wraps_the_comment_after_it() {
        let long = "w ".repeat(70);
        let body = format!("      SELECT a ,  # {long}\n      FROM t\n");
        let comment = format!("    # {long}\n");
        let out = wrap_comments(&format!("    query: >\n{body}{comment}    mode: full\n"));
        assert!(
            out.starts_with(&format!("    query: >\n{body}")),
            "body untouched"
        );
        let tail = out.strip_prefix(&format!("    query: >\n{body}")).unwrap();
        assert!(
            tail.lines().count() > 2,
            "the comment after the block wraps: {tail:?}"
        );
        assert!(
            tail.lines()
                .all(|l| l.chars().count() <= COMMENT_WRAP_WIDTH),
            "{tail:?}"
        );
        let mid = format!("    query: >\n{body}    key: v  # {long}\n");
        assert!(
            wrap_comments(&mid)
                .lines()
                .skip(3)
                .all(|l| l.chars().count() <= COMMENT_WRAP_WIDTH),
            "a line at the block's own indent is wrapped again"
        );
    }

    #[test]
    fn yaml_double_quote_escapes_each_special_character_in_one_fixed_form() {
        assert_eq!(
            yaml_double_quote("\u{85}\u{1}\u{7f}\u{2028}\u{2029}\u{FEFF}\u{FFFE}\u{FFFF}"),
            "\"\\x85\\x01\\x7F\\u2028\\u2029\\uFEFF\\uFFFE\\uFFFF\""
        );
    }
    use crate::init::{ColumnInfo, TableInfo};

    /// Cost+engine-aware parallelism (REPORT_full_vs_parallel.md).
    #[test]
    fn suggest_parallel_is_cost_and_engine_aware() {
        let big = 10_000_000;
        let wide = Some(4096);
        let narrow = Some(40);
        assert_eq!(suggest_parallel(big, wide, SourceType::Mysql).workers, 1);
        assert_eq!(
            suggest_parallel(500_000, wide, SourceType::Mysql).workers,
            1
        );
        assert_eq!(suggest_parallel(big, narrow, SourceType::Mysql).workers, 2);
        assert_eq!(
            suggest_parallel(big, narrow, SourceType::Postgres).workers,
            2
        );
        assert_eq!(suggest_parallel(big, wide, SourceType::Postgres).workers, 2);
        assert_eq!(suggest_parallel(big, wide, SourceType::Mssql).workers, 2);
        assert_eq!(suggest_parallel(big, None, SourceType::Mysql).workers, 2);
        for (rows, workers) in [(100_000, 1), (499_999, 1), (500_000, 2)] {
            assert_eq!(
                suggest_parallel(rows, None, SourceType::Postgres).workers,
                workers,
                "{rows} rows"
            );
        }
    }

    /// Correction #5: the peak-RSS estimate tracks the measured sweep (REPORT_full_vs_parallel.md) within ~10%, and over-estimates past 4 workers (the safe direction).
    #[test]
    fn peak_rss_estimate_matches_sweep() {
        let wide = 4096;
        let narrow = 40;
        let near = |est: u64, measured: u64| {
            let d = est.abs_diff(measured);
            assert!(
                d * 100 / measured <= 12,
                "estimate {est} too far from measured {measured}"
            );
        };
        near(estimate_peak_rss_mb(4, wide), 444);
        near(estimate_peak_rss_mb(1, narrow), 34);
        near(estimate_peak_rss_mb(4, narrow), 92);
        near(estimate_peak_rss_mb(8, narrow), 169);
        assert_eq!(per_worker_rss_mb(40), 18);
        assert!(per_worker_rss_mb(65_536) <= 130, "must clamp to ceiling");
    }

    /// The memory cap reduces workers only when the predicted peak would breach the budget.
    #[test]
    fn memory_cap_binds_only_under_budget() {
        assert_eq!(memory_capped_parallel(4, 4096, 256), 2);
        assert_eq!(memory_capped_parallel(4, 4096, 2048), 4);
        assert_eq!(memory_capped_parallel(4, 65_536, 1), 1);
        let two = 2 * per_worker_rss_mb(4096) + 16;
        assert_eq!(memory_capped_parallel(4, 4096, two), 2);
        assert_eq!(memory_capped_parallel(4, 4096, two - 1), 1);
    }

    /// A `public` table that the login does not find by its bare name is written with its schema in every mode.
    #[test]
    fn a_public_table_hidden_from_its_bare_name_is_written_with_its_schema() {
        for (hidden, relation, quoted) in [
            (false, "table: orders", r#"FROM "orders""#),
            (true, "table: public.orders", r#"FROM "public"."orders""#),
        ] {
            for (mode, want) in [
                ("full", relation),
                ("cdc", relation),
                ("incremental", quoted),
            ] {
                let mut info =
                    make_table(vec![col("id", "bigint"), col("updated_at", "timestamp")]);
                info.schema = "public".into();
                info.table = "orders".into();
                info.hidden = hidden;
                let block = export_block_lines(
                    &info,
                    SourceType::Postgres,
                    &InitYamlDestination::default(),
                    Some(mode),
                    false,
                    false,
                    0,
                    None,
                    &mut ScaffoldDecisions::default(),
                );
                assert!(
                    block.iter().any(|line| line.trim() == want),
                    "{mode}, hidden {hidden}: {block:#?}"
                );
            }
        }
    }

    /// The relation `rivet check` recovers from init's OWN `query:` block, per engine.
    #[test]
    fn check_recovers_the_relation_from_the_query_init_writes() {
        let dest = InitYamlDestination::default();
        let cases = [
            (SourceType::Mssql, "dbo", "full", "dbo.rivet_type_matrix"),
            (SourceType::Mysql, "shop", "full", "rivet_type_matrix"),
            (
                SourceType::Postgres,
                "public",
                "incremental",
                "rivet_type_matrix",
            ),
        ];
        for (engine, schema, mode, want) in cases {
            let mut info = make_table(vec![col("id", "bigint"), col("updated_at", "timestamp")]);
            info.schema = schema.into();
            info.table = "rivet_type_matrix".into();
            let block = export_block_lines(
                &info,
                engine,
                &dest,
                Some(mode),
                false,
                false,
                0,
                None,
                &mut ScaffoldDecisions::default(),
            )
            .join("\n");
            let query: String = block
                .lines()
                .skip_while(|l| !l.trim_start().starts_with("query:"))
                .skip(1)
                .take_while(|l| l.starts_with("      "))
                .map(str::trim)
                .collect::<Vec<_>>()
                .join(" ");
            assert!(
                !query.is_empty(),
                "{engine:?}: init must write a query: block here:\n{block}"
            );
            let got = crate::sql::table_from_simple_query(&query).map(|c| c.into_owned());
            let got = got.map(|t| {
                if want.contains('.') {
                    t
                } else {
                    t.rsplit('.').next().unwrap().to_string()
                }
            });
            assert_eq!(got.as_deref(), Some(want), "{engine:?}: {query}");
        }
    }

    /// Every CDC scaffold, per engine and warehouse, loads through the config loader, carries a first-run baseline, and writes a `load:` block (and promises load + compact) only where the loader accepts one.
    #[test]
    fn every_cdc_scaffold_has_a_baseline_and_a_load_block_only_where_the_loader_takes_it() {
        let readme = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("README.md"),
        )
        .unwrap();
        assert!(readme.contains(
            "SQL Server, MongoDB, Oracle, a non-`public` PostgreSQL schema or a single table that \
             cannot be paged get one export per table with `cdc.initial: snapshot`"
        ));
        let bq = InitYamlDestination {
            gcs_bucket: Some("b".into()),
            bigquery_project: Some("p".into()),
            bigquery_dataset: Some("d".into()),
            ..Default::default()
        };
        let ch = InitYamlDestination {
            s3_bucket: Some("b".into()),
            clickhouse_url: Some("http://localhost:8123".into()),
            clickhouse_database: Some("d".into()),
            ..Default::default()
        };
        let sf = InitYamlDestination {
            gcs_bucket: Some("b".into()),
            snowflake: Some(crate::init::InitSnowflakeTarget {
                account: "a".into(),
                user: "u".into(),
                private_key_path: "/k.p8".into(),
                role: None,
                warehouse: "w".into(),
                database: "d".into(),
                schema: "s".into(),
                storage_integration: "i".into(),
            }),
            ..Default::default()
        };
        let engines = [
            ("postgresql://u:p@localhost/db", "sales"),
            ("mysql://u:p@localhost/db", "db"),
            ("sqlserver://u:p@localhost/db", "dbo"),
            ("mongodb://u:p@localhost/db", "db"),
            ("oracle://u:p@localhost/db", "OWNER"),
        ];
        for (url, schema) in engines {
            let st = crate::init::source_type_of(url).unwrap();
            for (target, dest) in [
                (LoadTargetKind::Bigquery, &bq),
                (LoadTargetKind::Clickhouse, &ch),
                (LoadTargetKind::Snowflake, &sf),
            ] {
                let warehouse = target.label();
                let infos: Vec<TableInfo> = ["a", "b"]
                    .iter()
                    .map(|n| TableInfo {
                        cdc_capture_instance: None,
                        hidden: false,
                        cdc_unmineable: None,
                        schema: schema.into(),
                        table: (*n).into(),
                        ..make_table(vec![pk("id", "bigint")])
                    })
                    .collect();
                let single = scaffold_table(
                    &infos[0],
                    crate::init::source_type_of(url).unwrap(),
                    &crate::init::SourceProvenance::Inline,
                    dest,
                    Some("cdc"),
                    None,
                )
                .unwrap();
                let schema_wide = scaffold_schema(
                    &infos,
                    crate::init::source_type_of(url).unwrap(),
                    &crate::init::SourceProvenance::Inline,
                    "db",
                    dest,
                    Some("cdc"),
                    None,
                )
                .unwrap();
                let refused = st.refusal(crate::config::capability::Capability::CdcLoad(target));
                for Scaffold {
                    text: yaml,
                    decisions,
                } in [single, schema_wide]
                {
                    let cfg = crate::config::Config::from_yaml(&yaml).unwrap_or_else(|e| {
                        panic!("{url} -> {warehouse}: the scaffold must load: {e:#}\n{yaml}")
                    });
                    let ctx = format!("{url} -> {warehouse}:\n{yaml}");
                    for e in cfg
                        .exports
                        .iter()
                        .filter(|e| e.mode == crate::config::ExportMode::Cdc)
                    {
                        let c = e.cdc.as_ref().unwrap();
                        assert!(c.has_baseline(), "{} has no baseline; {ctx}", e.name);
                    }
                    let steps = crate::init::next_steps_block(
                        "c.yaml",
                        &crate::init::SourceProvenance::Inline,
                        Some("cdc"),
                        &decisions,
                    ) + crate::init::no_load_note(&decisions);
                    assert!(!steps.contains("CHANGES ONLY"), "{steps}\n{ctx}");
                    if refused.is_some() {
                        assert!(cfg.load.is_none(), "{ctx}");
                        assert!(yaml.contains(NO_LOAD_BLOCK), "{ctx}");
                        assert!(
                            !steps.contains("rivet load    -c")
                                && steps.contains("No `load:` block"),
                            "{steps}\n{ctx}"
                        );
                    } else {
                        assert!(cfg.load.is_some(), "{ctx}");
                        assert!(steps.contains("rivet load    -c"), "{steps}\n{ctx}");
                        assert_eq!(
                            steps.contains("rivet compact -c"),
                            warehouse != "clickhouse",
                            "{steps}\n{ctx}"
                        );
                    }
                }
            }
        }
    }

    /// The decisions a scaffold's text shows, read back the way init used to grep for them.
    fn decisions_read_from(text: &str) -> ScaffoldDecisions {
        let marked = |marker: &str| {
            let mut out = Vec::new();
            let mut current: Option<&str> = None;
            for line in text.lines() {
                if let Some(rest) = line.strip_prefix("  - name: ") {
                    current = Some(rest.trim());
                } else if line.contains(marker)
                    && let Some(name) = current.take()
                {
                    out.push(name.to_string());
                }
            }
            out
        };
        ScaffoldDecisions {
            has_baseline: text.lines().any(|l| {
                l.starts_with("      backfill: auto") || l.starts_with("      initial: snapshot")
            }),
            has_load: text.contains("\nload:"),
            compacts: text.contains("\n  layout: base_buffer")
                || text.contains("\n  # layout: base_buffer is the default"),
            cdc_without_baseline: text.contains("# no baseline: a table named `snapshot`"),
            has_delta: text
                .lines()
                .any(|l| matches!(l.trim(), "mode: cdc" | "mode: incremental")),
            load_refused: text.contains(NO_LOAD_BLOCK),
            decimal_review: text.contains("# REVIEW: DDL has no numeric(p,s)"),
            skipped: text
                .lines()
                .filter_map(|l| l.trim_start().strip_prefix("# SKIPPED "))
                .map(|rest| {
                    let rest = rest.strip_prefix("collection ").unwrap_or(rest);
                    rest.split(':').next().unwrap().trim().to_string()
                })
                .collect(),
            needs_cursor: marked(INIT_CURSOR_REVIEW_MARKER),
            insert_only: marked(INIT_INSERT_ONLY_MARKER),
            no_chunk_key: marked(INIT_NO_CHUNK_KEY_MARKER),
            skip_reasons: Vec::new(),
        }
    }

    /// Every decision the scaffold reports is the one its text shows, over scaffolds that flip each one.
    #[test]
    fn scaffold_decisions_agree_with_the_rendered_text() {
        let inline = crate::init::SourceProvenance::Inline;
        let bq = InitYamlDestination {
            gcs_bucket: Some("b".into()),
            bigquery_project: Some("p".into()),
            bigquery_dataset: Some("d".into()),
            ..Default::default()
        };
        let ch = InitYamlDestination {
            s3_bucket: Some("b".into()),
            clickhouse_url: Some("http://localhost:8123".into()),
            clickhouse_database: Some("d".into()),
            ..Default::default()
        };
        let sf = InitYamlDestination {
            gcs_bucket: Some("b".into()),
            snowflake: Some(crate::init::InitSnowflakeTarget {
                account: "a".into(),
                user: "u".into(),
                private_key_path: "/k.p8".into(),
                role: None,
                warehouse: "w".into(),
                database: "d".into(),
                schema: "s".into(),
                storage_integration: "i".into(),
            }),
            ..Default::default()
        };
        let none = InitYamlDestination::default();
        let named = |n: &str, cols: Vec<ColumnInfo>| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            table: n.into(),
            ..make_table(cols)
        };
        let keyed = |n: &str| named(n, vec![pk("id", "bigint"), col("updated_at", "timestamp")]);
        let keyless = |n: &str| named(n, vec![col("email", "text")]);
        let by_id = |n: &str| named(n, vec![pk("id", "bigint")]);
        let decimal = named("ledger", vec![pk("id", "bigint"), col("amount", "numeric")]);
        let pg = "postgresql://u:p@localhost/db";
        let table =
            |info: &TableInfo, url: &str, dest: &InitYamlDestination, mode: Option<&str>| {
                scaffold_table(
                    info,
                    crate::init::source_type_of(url).unwrap(),
                    &inline,
                    dest,
                    mode,
                    None,
                )
                .unwrap()
            };
        let schema = |infos: &[TableInfo], url: &str, dest: &InitYamlDestination, mode| {
            scaffold_schema(
                infos,
                crate::init::source_type_of(url).unwrap(),
                &inline,
                "db",
                dest,
                mode,
                None,
            )
            .unwrap()
        };
        let scaffolds = [
            table(&keyed("orders"), pg, &none, None),
            table(&keyed("orders"), pg, &bq, Some("full")),
            table(&keyed("orders"), pg, &bq, Some("incremental")),
            table(&keyed("orders"), pg, &ch, Some("incremental")),
            table(&keyed("orders"), pg, &sf, Some("incremental")),
            table(&keyed("orders"), pg, &sf, Some("cdc")),
            table(&by_id("orders"), pg, &none, Some("incremental")),
            table(&keyless("orders"), pg, &none, Some("incremental")),
            table(&keyless("orders"), pg, &none, Some("time_window")),
            table(&keyless("orders"), pg, &none, Some("chunked")),
            table(&keyed("orders"), pg, &bq, Some("cdc")),
            table(&keyed("snapshot"), pg, &bq, Some("cdc")),
            table(
                &keyed("orders"),
                "oracle://u:p@localhost/db",
                &sf,
                Some("cdc"),
            ),
            table(&decimal, pg, &none, None),
            schema(&[keyed("Orders"), keyed("plain")], pg, &bq, Some("cdc")),
            schema(
                &[keyed("user-events"), keyed("plain")],
                "mongodb://u:p@localhost/db",
                &ch,
                None,
            ),
        ];
        for s in &scaffolds {
            assert_eq!(s.decisions.skip_reasons.len(), s.decisions.skipped.len());
            let shown = ScaffoldDecisions {
                skip_reasons: Vec::new(),
                ..s.decisions.clone()
            };
            assert_eq!(shown, decisions_read_from(&s.text), "{}", s.text);
        }
        let flips = |f: fn(&ScaffoldDecisions) -> bool| {
            let on = scaffolds.iter().filter(|s| f(&s.decisions)).count();
            on > 0 && on < scaffolds.len()
        };
        type Flag = fn(&ScaffoldDecisions) -> bool;
        let fields: [(&str, Flag); 10] = [
            ("has_baseline", |d| d.has_baseline),
            ("has_load", |d| d.has_load),
            ("compacts", |d| d.compacts),
            ("has_delta", |d| d.has_delta),
            ("load_refused", |d| d.load_refused),
            ("decimal_review", |d| d.decimal_review),
            ("skipped", |d| !d.skipped.is_empty()),
            ("needs_cursor", |d| !d.needs_cursor.is_empty()),
            ("insert_only", |d| !d.insert_only.is_empty()),
            ("no_chunk_key", |d| !d.no_chunk_key.is_empty()),
        ];
        for (field, f) in fields {
            assert!(flips(f), "the matrix never flips `{field}`");
        }
    }

    /// Per-table CDC scaffolds whose names sanitise to one identifier still load.
    #[test]
    fn per_table_cdc_scaffold_gives_colliding_names_distinct_slots_and_checkpoints() {
        let names = ["Orders", "orders", "ORDERS", "order_items", "plain"];
        for (url, key) in [
            ("postgresql://u:p@localhost/db", "slot: "),
            ("sqlserver://u:p@localhost/db", "checkpoint: "),
        ] {
            let infos: Vec<TableInfo> = names
                .iter()
                .map(|n| TableInfo {
                    cdc_capture_instance: None,
                    hidden: false,
                    cdc_unmineable: None,
                    schema: "sales".into(),
                    table: (*n).into(),
                    ..make_table(vec![col("id", "bigint")])
                })
                .collect();
            let yaml = generate_schema_config(
                &infos,
                url,
                &crate::init::SourceProvenance::Inline,
                "db",
                &InitYamlDestination::default(),
                Some("cdc"),
                None,
            )
            .unwrap();
            crate::config::Config::from_yaml(&yaml)
                .unwrap_or_else(|e| panic!("{url}: generated config refused: {e:#}\n{yaml}"));
            let values = |k: &str| -> Vec<String> {
                yaml.lines()
                    .filter_map(|l| l.trim_start().strip_prefix(k))
                    .map(|v| v.split_whitespace().next().unwrap().to_lowercase())
                    .collect()
            };
            for k in ["checkpoint: ", key] {
                let v = values(k);
                let distinct: std::collections::HashSet<_> = v.iter().collect();
                assert_eq!(v.len(), names.len(), "{k}\n{yaml}");
                assert_eq!(distinct.len(), v.len(), "{k} collides: {v:?}");
            }
            assert!(yaml.contains("checkpoint: ./cdc/plain.ckpt "), "{yaml}");
            let flat: Vec<&str> = yaml.split_whitespace().filter(|w| *w != "#").collect();
            assert!(!flat.join(" ").contains("omit to stream"), "{yaml}");
        }
        let cdc: crate::config::CdcExportConfig = serde_yaml_ng::from_str("{}").unwrap();
        assert!(
            cdc.until_current,
            "omitting until_current keeps the bounded drain"
        );
    }

    #[test]
    fn a_cdc_scaffold_names_the_stream_object_each_engine_reads() {
        let lines_for = |st: SourceType, info: &TableInfo| {
            let mut d = ScaffoldDecisions::default();
            cdc_export_lines(
                info,
                st,
                &InitYamlDestination::default(),
                "dbo.payments",
                (0, "payments"),
                false,
                &mut d,
            )
            .join("\n")
        };
        let mut info = make_table(vec![pk("id", "bigint")]);
        info.schema = "dbo".into();
        let derived = lines_for(SourceType::Mssql, &info);
        assert!(
            derived.contains("      capture_instance: dbo_payments  # CDC is not enabled on this table yet: EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'payments', @role_name = NULL, @capture_instance = N'dbo_payments';"),
            "{derived}"
        );
        info.cdc_capture_instance = Some("ci_payments_v2".into());
        let read = lines_for(SourceType::Mssql, &info);
        assert!(
            read.contains("      capture_instance: ci_payments_v2  # the instance cdc.change_tables holds for this table"),
            "{read}"
        );
        assert!(!read.contains("dbo_payments"), "{read}");
        let pg = lines_for(SourceType::Postgres, &info);
        assert!(pg.contains("      slot: rivet_payments  #"), "{pg}");
        assert!(pg.contains("    mode: cdc"), "{pg}");
    }

    #[test]
    fn the_header_names_a_table_outside_public_with_its_schema_where_the_engine_has_one() {
        for (url, outside) in [
            ("postgresql://u:p@h/d", "sales.payments"),
            ("mysql://u:p@h/shop", "payments"),
            ("sqlserver://u:p@h/db", "sales.payments"),
            ("oracle://u:p@h/ORCL", "sales.payments"),
            ("mongodb://u:p@h/appdb", "sales.payments"),
        ] {
            for (schema, want) in [("sales", outside), ("public", "payments")] {
                let mut info = make_table(vec![pk("id", "bigint")]);
                info.schema = schema.into();
                let text = generate_config(
                    &info,
                    url,
                    &crate::init::SourceProvenance::Inline,
                    &InitYamlDestination::default(),
                    Some("full"),
                    None,
                )
                .unwrap();
                assert_eq!(
                    text.lines().next(),
                    Some(format!("# Generated by rivet init — {want} (~100 rows)").as_str()),
                    "{url} {schema}"
                );
            }
        }
    }

    pub(super) fn make_table(cols: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "public".into(),
            table: "payments".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: cols,
        }
    }

    pub(super) fn col(name: &str, ty: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type: ty.into(),
            is_primary_key: false,
            is_nullable: true,
            numeric_precision: None,
            numeric_scale: None,
            is_indexed: false,
            ..Default::default()
        }
    }

    pub(super) fn pk(name: &str, ty: &str) -> ColumnInfo {
        ColumnInfo {
            is_primary_key: true,
            is_nullable: false,
            ..col(name, ty)
        }
    }

    fn scaffold(
        mode: &str,
        dest: &InitYamlDestination,
        cols: Vec<ColumnInfo>,
    ) -> crate::config::Config {
        let yaml = generate_config(
            &make_table(cols),
            "postgresql://localhost/db",
            &crate::init::SourceProvenance::Inline,
            dest,
            Some(mode),
            None,
        )
        .expect("scaffold");
        crate::config::Config::from_yaml(&yaml)
            .unwrap_or_else(|e| panic!("the generated config must load: {e:#}\n{yaml}"))
    }

    /// Without a `cursor_column` an incremental export has no delta mechanism at all.
    #[test]
    fn a_scaffolded_incremental_export_carries_the_cursor_its_second_run_needs() {
        let cfg = scaffold(
            "incremental",
            &Default::default(),
            vec![pk("id", "bigint"), col("updated_at", "timestamp")],
        );
        let e = &cfg.exports[0];
        assert_eq!(e.mode, crate::config::ExportMode::Incremental);
        assert_eq!(
            e.cursor_column.as_deref(),
            Some("updated_at"),
            "the generated file must name the cursor the second run resumes from"
        );
    }

    /// A CDC stream needs both halves to be repeatable.
    #[test]
    fn a_scaffolded_cdc_export_carries_a_resume_position_and_a_bounded_run() {
        let cfg = scaffold(
            "cdc",
            &Default::default(),
            vec![pk("id", "bigint"), col("updated_at", "timestamp")],
        );
        let e = cfg
            .exports
            .iter()
            .find(|e| e.mode == crate::config::ExportMode::Cdc)
            .expect("the cdc export");
        let cdc = e
            .cdc
            .as_ref()
            .expect("a cdc scaffold must carry a cdc: block");
        assert!(
            cdc.checkpoint.is_some(),
            "no checkpoint: the next run re-anchors instead of resuming"
        );
        assert!(
            cdc.until_current,
            "an unbounded first run never returns, so there is no second run to be a delta"
        );
    }

    /// Against a PostgreSQL standby the scaffold's CDC drain is unbounded (a bounded one is refused there).
    #[test]
    fn a_cdc_scaffold_for_a_postgres_standby_drains_unbounded_and_still_loads() {
        let yaml = |mode: &str| {
            generate_config(
                &make_table(vec![pk("id", "bigint")]),
                "postgresql://localhost/db",
                &crate::init::SourceProvenance::Inline,
                &Default::default(),
                Some(mode),
                None,
            )
            .expect("scaffold")
        };
        let (cdc, full) = (yaml("cdc"), yaml("full"));
        assert!(cdc.contains(BOUNDED_DRAIN_LINE), "{cdc}");
        let never =
            || -> bool { panic!("only a bounded CDC scaffold on PostgreSQL asks the source") };
        assert_eq!(
            for_source(cdc.clone(), Some(SourceType::Postgres), || false),
            cdc
        );
        assert_eq!(for_source(cdc.clone(), Some(SourceType::Mysql), never), cdc);
        assert_eq!(
            for_source(full.clone(), Some(SourceType::Postgres), never),
            full
        );
        let standby = for_source(cdc.clone(), Some(SourceType::Postgres), || true);
        assert!(!standby.contains(BOUNDED_DRAIN_LINE), "{standby}");
        assert!(
            standby.contains("      until_current: false  # the source is a standby (in recovery)"),
            "{standby}"
        );
        assert!(
            standby
                .lines()
                .all(|l| l.chars().count() <= COMMENT_WRAP_WIDTH),
            "{standby}"
        );
        let cfg = crate::config::Config::from_yaml(&standby).expect("the standby scaffold loads");
        let stream = cfg
            .exports
            .iter()
            .find(|e| e.mode == crate::config::ExportMode::Cdc)
            .expect("the cdc export");
        assert!(!stream.cdc.as_ref().unwrap().until_current);
    }

    /// `--bigquery-project/--dataset` is what scaffolds the `load:` block, and a DELTA mode must get the base+buffer layout.
    #[test]
    fn only_a_delta_mode_scaffolds_the_base_and_buffer_load_layout() {
        let dest = InitYamlDestination {
            bigquery_project: Some("proj".into()),
            bigquery_dataset: Some("ds".into()),
            ..Default::default()
        };
        let cols = || vec![pk("id", "bigint"), col("updated_at", "timestamp")];

        for mode in ["incremental", "cdc"] {
            let cfg = scaffold(mode, &dest, cols());
            let load = cfg
                .load
                .as_ref()
                .unwrap_or_else(|| panic!("{mode}: --bigquery-* must scaffold a load: block"));
            assert!(
                load.layout.is_some(),
                "{mode} carries deltas, so the load must land base+buffer for compact to merge"
            );
        }

        let full = scaffold("full", &dest, cols());
        let load = full.load.as_ref().expect("full still gets a load: block");
        assert!(
            load.layout.is_none(),
            "a full load overwrites its table — a layout key here promises a compaction \
             cycle that never runs"
        );
    }

    /// Bug hunt 2026-08-09: `time_window`'s `time_column` MUST be a timestamp.
    #[test]
    fn time_window_never_scaffolds_an_integer_pk_as_time_column() {
        let id_pk = ColumnInfo {
            name: "id".into(),
            data_type: "bigint".into(),
            is_primary_key: true,
            is_nullable: false,
            numeric_precision: None,
            numeric_scale: None,
            is_indexed: false,
            ..Default::default()
        };
        let info = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "public".into(),
            table: "orders".into(),
            row_estimate: 1_000_000,
            total_bytes: Some(1 << 30),
            columns: vec![
                id_pk,
                col("customer_name", "text"),
                col("amount", "numeric"),
            ],
        };
        assert_eq!(info.chosen_cursor_column().as_deref(), Some("id"));
        assert_eq!(info.chosen_time_column(), None);
        let yaml = generate_config(
            &info,
            "postgresql://localhost/db",
            &crate::init::SourceProvenance::Inline,
            &Default::default(),
            Some("time_window"),
            None,
        )
        .expect("scaffold");
        assert!(
            !yaml.contains("time_column: id"),
            "must NOT scaffold the integer PK as a time_column:\n{yaml}"
        );
        assert!(
            yaml.contains("REVIEW: no timestamp column detected"),
            "must emit the honest REVIEW marker:\n{yaml}"
        );
    }

    /// #159 (correctness): the cursor the YAML renders and the cursor the strategy_snapshot records must be the SAME picker.
    #[test]
    fn incremental_scaffolds_coalesce_for_a_nullable_cursor_with_a_fallback() {
        let c = |name: &str, ty: &str, pk: bool, nullable: bool| ColumnInfo {
            name: name.into(),
            data_type: ty.into(),
            is_primary_key: pk,
            is_nullable: nullable,
            numeric_precision: None,
            numeric_scale: None,
            is_indexed: false,
            ..Default::default()
        };
        let info = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "public".into(),
            table: "events".into(),
            row_estimate: 500_000,
            total_bytes: Some(1 << 30),
            columns: vec![
                c("id", "bigint", true, false),
                c("created_at", "timestamp", false, false),
                c("updated_at", "timestamp", false, true),
            ],
        };
        let yaml = generate_config(
            &info,
            "postgresql://localhost/db",
            &crate::init::SourceProvenance::Inline,
            &Default::default(),
            Some("incremental"),
            None,
        )
        .expect("scaffold");
        assert!(yaml.contains("cursor_column: updated_at"), "{yaml}");
        assert!(
            yaml.contains("incremental_cursor_mode: coalesce"),
            "nullable cursor must scaffold coalesce: {yaml}"
        );
        assert!(
            yaml.contains("cursor_fallback_column: created_at"),
            "coalesce needs a not-null fallback: {yaml}"
        );
    }

    #[test]
    fn incremental_cursor_matches_between_yaml_and_snapshot() {
        let info = make_table(vec![
            col("id", "bigint"),
            col("created_at", "timestamp"),
            col("updated_at", "timestamp"),
        ]);
        let yaml = generate_config(
            &info,
            "postgresql://localhost/db",
            &crate::init::SourceProvenance::Inline,
            &Default::default(),
            Some("incremental"),
            None,
        )
        .expect("scaffold");
        let snap_col = decided_strategy(&info, Some("incremental"), true).key_column;
        let rendered = yaml
            .lines()
            .find_map(|l| l.trim().strip_prefix("cursor_column:"))
            .map(|c| c.trim().to_string());
        assert_eq!(
            rendered, snap_col,
            "YAML cursor and snapshot key_column must be the SAME picker"
        );
        assert_eq!(rendered.as_deref(), Some("updated_at"));

        let bare = make_table(vec![col("id", "bigint"), col("name", "text")]);
        let yaml2 = generate_config(
            &bare,
            "postgresql://localhost/db",
            &crate::init::SourceProvenance::Inline,
            &Default::default(),
            Some("incremental"),
            None,
        )
        .expect("scaffold");
        assert!(
            !yaml2
                .lines()
                .any(|l| l.trim().starts_with("cursor_column:")),
            "no timestamp ⇒ no phantom cursor_column, just a REVIEW note:\n{yaml2}"
        );
        assert_eq!(
            decided_strategy(&bare, Some("incremental"), true).key_column,
            None
        );
    }

    /// #146: the scaffold records the SAME posture init connected with, so the generated config works against the same host with no hand edit.
    #[test]
    fn scaffold_records_the_tls_posture_it_connected_with() {
        use crate::config::{TlsConfig, TlsMode};
        let info = make_table(vec![col("id", "bigint")]);
        let disable = TlsConfig {
            mode: TlsMode::Disable,
            ..Default::default()
        };
        let yaml = generate_config(
            &info,
            "mysql://h.example:3306/db",
            &crate::init::SourceProvenance::Inline,
            &Default::default(),
            None,
            Some(&disable),
        )
        .expect("scaffold");
        assert!(
            yaml.contains("tls: { mode: disable }"),
            "the explicit opt-in must be IN the file, not a memory:\n{yaml}"
        );

        let verify = TlsConfig {
            mode: TlsMode::VerifyFull,
            ca_file: Some("/etc/rivet/ca.pem".into()),
            ..Default::default()
        };
        let yaml = generate_config(
            &info,
            "mysql://h.example:3306/db",
            &crate::init::SourceProvenance::Inline,
            &Default::default(),
            None,
            Some(&verify),
        )
        .expect("scaffold");
        assert!(
            yaml.contains("tls: { mode: verify-full, ca_file: /etc/rivet/ca.pem }"),
            "verify-full + private CA must round-trip into the block:\n{yaml}"
        );
        let cfg = crate::config::Config::from_yaml(&yaml).expect("generated yaml must load");
        let tls = cfg.source.tls.expect("tls block present");
        assert_eq!(tls.ca_file.as_deref(), Some("/etc/rivet/ca.pem"));

        let yaml = generate_config(
            &info,
            "mysql://h.example:3306/db",
            &crate::init::SourceProvenance::Inline,
            &Default::default(),
            None,
            None,
        )
        .expect("scaffold");
        assert!(!yaml.contains("tls:"), "no flag must add no block:\n{yaml}");
    }

    fn decimal_col(name: &str, p: u32, s: i32) -> ColumnInfo {
        ColumnInfo {
            numeric_precision: Some(p),
            numeric_scale: Some(s),
            is_indexed: false,
            ..col(name, "numeric")
        }
    }

    fn unbounded_col(name: &str) -> ColumnInfo {
        col(name, "numeric")
    }

    /// The `name:` and the destination location of every export a scaffold writes.
    fn names_and_places(yaml: &str) -> Vec<(String, String)> {
        let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(yaml).expect("the scaffold parses");
        doc["exports"]
            .as_sequence()
            .expect("exports")
            .iter()
            .map(|e| {
                let d = &e["destination"];
                let place = d["prefix"]
                    .as_str()
                    .or(d["path"].as_str())
                    .unwrap_or("")
                    .to_string();
                (e["name"].as_str().unwrap().to_string(), place)
            })
            .collect()
    }

    /// A batch and a CDC scaffold of one table, on every engine and destination, never share an export name (the state keys a load spec by it) and never put one prefix inside the other (a load lists its prefix recursively).
    #[test]
    fn a_batch_and_a_cdc_scaffold_of_one_table_share_no_name_and_nest_no_prefix() {
        let info = make_table(vec![col("id", "bigint")]);
        let dests = [
            InitYamlDestination::default(),
            InitYamlDestination {
                gcs_bucket: Some("b".into()),
                ..Default::default()
            },
            InitYamlDestination {
                s3_bucket: Some("b".into()),
                ..Default::default()
            },
            InitYamlDestination {
                azure: Some(crate::init::InitAzureTarget {
                    container: "b".into(),
                    account: "a".into(),
                    endpoint: None,
                }),
                ..Default::default()
            },
        ];
        for url in [
            "postgresql://u@localhost/db",
            "mysql://u@localhost/db",
            "sqlserver://u@localhost/db",
            "mongodb://u@localhost/db",
            "oracle://u@localhost:1521/FREEPDB1",
        ] {
            for dest in &dests {
                let render = |mode: Option<&str>| {
                    names_and_places(
                        &generate_config(
                            &info,
                            url,
                            &crate::init::SourceProvenance::Inline,
                            dest,
                            mode,
                            None,
                        )
                        .unwrap(),
                    )
                };
                let batch = render(None);
                let cdc = render(Some("cdc"));
                for (bn, bp) in &batch {
                    for (cn, cp) in &cdc {
                        assert_ne!(bn, cn, "{url}: one name for batch and cdc");
                        let nested = |a: &str, b: &str| {
                            let (a, b) = (a.trim_start_matches("./"), b.trim_start_matches("./"));
                            a.starts_with(b) || b.starts_with(a)
                        };
                        assert!(!nested(bp, cp), "{url}: {bp} and {cp} nest");
                    }
                }
            }
        }
    }

    /// A table the Oracle capture would refuse is left out of a CDC scaffold with the capture's own reason, and a schema-wide CDC scaffold keeps the tables it can capture.
    #[test]
    fn an_oracle_table_logminer_cannot_mine_is_left_out_of_a_cdc_scaffold() {
        let url = "oracle://u@localhost:1521/FREEPDB1";
        let mut blob = make_table(vec![col("ID", "bigint")]);
        blob.table = "DOCS".into();
        blob.cdc_unmineable = Some("oracle cdc: `APP.DOCS` cannot be captured: B BLOB".into());
        let mut plain = make_table(vec![col("ID", "bigint")]);
        plain.table = "ORDERS".into();
        let scaffold = |mode: Option<&str>| {
            scaffold_schema(
                &[blob.clone(), plain.clone()],
                crate::init::source_type_of(url).unwrap(),
                &crate::init::SourceProvenance::Inline,
                "schema APP",
                &InitYamlDestination::default(),
                mode,
                None,
            )
            .unwrap()
        };
        let cdc = scaffold(Some("cdc"));
        assert_eq!(cdc.decisions.skipped, ["DOCS"], "{}", cdc.text);
        assert!(
            cdc.text.contains("# SKIPPED DOCS: oracle cdc:"),
            "{}",
            cdc.text
        );
        let cfg = crate::config::Config::from_yaml(&cdc.text)
            .unwrap_or_else(|e| panic!("{e:#}\n{}", cdc.text));
        assert_eq!(
            cfg.exports
                .iter()
                .map(|e| e.name.as_str())
                .collect::<Vec<_>>(),
            vec![cfg.exports[0].name.as_str()],
            "{}",
            cdc.text
        );
        assert!(
            cfg.exports[0].name.to_lowercase().contains("orders"),
            "{}",
            cdc.text
        );
        let batch = scaffold(None);
        assert!(batch.decisions.skipped.is_empty(), "{}", batch.text);
        assert!(!batch.text.contains("SKIPPED"), "{}", batch.text);
    }

    /// A CDC scaffold that leaves out every table it was given, one table or a schema, is refused by code naming each table and its reason.
    #[test]
    fn a_cdc_scaffold_that_leaves_out_every_table_is_refused_by_code() {
        let url = "oracle://u@localhost:1521/FREEPDB1";
        let unmineable = |name: &str, why: &str| {
            let mut t = make_table(vec![col("ID", "bigint")]);
            t.table = name.into();
            t.cdc_unmineable = Some(format!(
                "oracle cdc: `APP.{name}` cannot be captured: {why}"
            ));
            t
        };
        let blob = unmineable("DOCS", "B BLOB");
        let long = unmineable("A_NAME_LONGER_THAN_LOGMINER_READS", "over 30 bytes");
        let mut plain = make_table(vec![col("ID", "bigint")]);
        plain.table = "ORDERS".into();
        let refused = |s: &Scaffold, tables: usize| {
            crate::init::refuse_nothing_exportable(&s.decisions, tables).err()
        };
        let schema = |infos: &[TableInfo]| {
            scaffold_schema(
                infos,
                crate::init::source_type_of(url).unwrap(),
                &crate::init::SourceProvenance::Inline,
                "schema APP",
                &InitYamlDestination::default(),
                Some("cdc"),
                None,
            )
            .unwrap()
        };
        let one = scaffold_table(
            &blob,
            crate::init::source_type_of(url).unwrap(),
            &crate::init::SourceProvenance::Inline,
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        let err = refused(&one, 1).expect("a lone unmineable table is refused");
        crate::error::assert_coded(&err, "RIVET_INIT_NOTHING_EXPORTABLE", 5);
        assert!(format!("{err:#}").contains("DOCS: oracle cdc:"), "{err:#}");
        let all = schema(&[blob.clone(), long.clone()]);
        let err = refused(&all, 2).expect("a schema of unmineable tables is refused");
        crate::error::assert_coded(&err, "RIVET_INIT_NOTHING_EXPORTABLE", 5);
        for why in ["B BLOB", "over 30 bytes"] {
            assert!(format!("{err:#}").contains(why), "{err:#}");
        }
        let huge = unmineable(&"X".repeat(100), "name over 30 bytes");
        let err = refused(&schema(&[huge.clone(), blob.clone()]), 2).expect("refused");
        let text = format!("{err:#}");
        let reasons: Vec<&str> = text.lines().skip(1).collect();
        assert_eq!(reasons.len(), 2, "{text}");
        assert!(
            reasons[0].starts_with(&format!("  {}: oracle cdc:", huge.table)),
            "{text}"
        );
        assert!(reasons[1].starts_with("  DOCS: oracle cdc:"), "{text}");
        assert!(refused(&schema(&[blob, long, plain]), 3).is_none());
        let mut coll = make_table(vec![col("_id", "text")]);
        coll.table = "my-coll".into();
        let mongo = scaffold_table(
            &coll,
            crate::init::source_type_of("mongodb://u@localhost/db").unwrap(),
            &crate::init::SourceProvenance::Inline,
            &InitYamlDestination::default(),
            None,
            None,
        )
        .unwrap();
        let err = refused(&mongo, 1).expect("a lone collection the gate refuses is refused");
        crate::error::assert_coded(&err, "RIVET_INIT_NOTHING_EXPORTABLE", 5);
        assert!(
            format!("{err:#}").contains("`table:` identifier gate"),
            "{err:#}"
        );
    }

    /// A CDC scaffold leaves out a table whose name fails the `table:` gate on every engine, names the gate, and is refused when that leaves nothing.
    #[test]
    fn a_cdc_scaffold_leaves_out_a_name_the_table_gate_refuses_on_every_engine() {
        let engines = [
            ("postgresql://u@h/db", "orders"),
            ("mysql://u@h/db", "orders"),
            ("sqlserver://u@h/db", "orders"),
            ("mongodb://u@h/db", "orders"),
            ("oracle://u@h:1521/F", "ORDERS"),
        ];
        let table = |schema: &str, name: &str| {
            let mut t = make_table(vec![col("id", "bigint")]);
            t.schema = schema.into();
            t.table = name.into();
            t
        };
        let one = |url: &str, t: &TableInfo, mode: Option<&str>| {
            scaffold_table(
                t,
                crate::init::source_type_of(url).unwrap(),
                &crate::init::SourceProvenance::Inline,
                &InitYamlDestination::default(),
                mode,
                None,
            )
            .unwrap()
        };
        for (url, good) in engines {
            for bad in ["my-coll", "My Table", "1tbl", "a b"] {
                let cdc = one(url, &table("public", bad), Some("cdc"));
                assert_eq!(cdc.decisions.skipped, [bad], "{url}: {}", cdc.text);
                assert!(
                    cdc.text.contains(&format!("{bad}: its name cannot pass")),
                    "{url}: {}",
                    cdc.text
                );
                assert!(
                    cdc.decisions.skip_reasons[0].contains("`table:` identifier gate"),
                    "{url}: {:?}",
                    cdc.decisions.skip_reasons
                );
                assert!(!cdc.text.contains("mode: cdc"), "{url}: {}", cdc.text);
                let err = crate::init::refuse_nothing_exportable(&cdc.decisions, 1)
                    .expect_err("a lone refused name leaves nothing");
                crate::error::assert_coded(&err, "RIVET_INIT_NOTHING_EXPORTABLE", 5);
                assert!(format!("{err:#}").contains(bad), "{url}: {err:#}");
            }
            let three = table("a", "b.c.d");
            if url.starts_with("sqlserver")
                || url.starts_with("oracle")
                || url.starts_with("postgresql")
            {
                let cdc = one(url, &three, Some("cdc"));
                assert_eq!(cdc.decisions.skipped, ["b.c.d"], "{url}: {}", cdc.text);
            }
            let ok = one(url, &table("public", good), Some("cdc"));
            assert!(ok.decisions.skipped.is_empty(), "{url}: {}", ok.text);
            assert!(ok.text.contains("mode: cdc"), "{url}: {}", ok.text);
            crate::config::Config::from_yaml(&ok.text)
                .unwrap_or_else(|e| panic!("{e:#}\n{}", ok.text));
            if !url.starts_with("mongodb") {
                for mode in [None, Some("full")] {
                    let batch = one(url, &table("public", "my-coll"), mode);
                    assert!(
                        batch.decisions.skipped.is_empty(),
                        "{url} {mode:?}: {}",
                        batch.text
                    );
                }
            }
        }
        let url = "mysql://u@h/db";
        let tables = [
            table("public", "a_ok"),
            table("public", "B-bad"),
            table("public", "c_ok"),
        ];
        let mixed = scaffold_schema(
            &tables,
            crate::init::source_type_of(url).unwrap(),
            &crate::init::SourceProvenance::Inline,
            "schema x",
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        assert_eq!(mixed.decisions.skipped, ["B-bad"], "{}", mixed.text);
        assert!(crate::init::refuse_nothing_exportable(&mixed.decisions, 3).is_ok());
    }

    #[test]
    fn a_skip_reason_holding_line_breaks_stays_one_comment_and_injects_no_yaml() {
        let url = "oracle://u@localhost:1521/FREEPDB1";
        let mut bad = make_table(vec![col("ID", "bigint")]);
        bad.table = "DOCS".into();
        bad.cdc_unmineable = Some(
            "column \"A\nexports:\n- name: injected\r\u{2028}b: 1\u{85}c: 2\" cannot be mined"
                .into(),
        );
        let mut plain = make_table(vec![col("ID", "bigint")]);
        plain.table = "ORDERS".into();
        let out = scaffold_schema(
            &[bad, plain],
            crate::init::source_type_of(url).unwrap(),
            &crate::init::SourceProvenance::Inline,
            "schema APP",
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        let cfg = crate::config::Config::from_yaml(&out.text)
            .unwrap_or_else(|e| panic!("{e:#}\n{}", out.text));
        assert_eq!(cfg.exports.len(), 1, "{}", out.text);
        assert!(!out.text.contains("injected\n"), "{}", out.text);
        assert_eq!(
            out.text
                .lines()
                .filter(|l| l.contains("SKIPPED DOCS"))
                .count(),
            1,
            "{}",
            out.text
        );
    }

    #[test]
    fn the_output_stem_is_the_file_name_in_lowercase_letters_digits_and_underscores() {
        assert_eq!(output_stem("staging.yaml").as_deref(), Some("staging"));
        assert_eq!(
            output_stem("/etc/rivet/Prod-EU.v2.yaml").as_deref(),
            Some("prod_eu_v2")
        );
        assert_eq!(output_stem("./--.yaml"), None);
        assert_eq!(output_stem("Café.yaml").as_deref(), Some("caf"));
    }

    #[test]
    fn a_slot_named_from_the_stem_fits_postgres_and_keeps_the_default_without_one() {
        assert_eq!(
            slot_name(Some("staging"), "public_cdc"),
            "rivet_staging_public_cdc"
        );
        assert_eq!(slot_name(None, "public_cdc"), "rivet_public_cdc");
        assert_eq!(slot_name(None, "Orders"), "rivet_orders");
        let long = slot_name(Some(&"s".repeat(80)), "t");
        assert_eq!(long.len(), SLOT_NAME_MAX);
        assert!(
            long.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        );
    }

    #[test]
    fn a_server_id_from_the_stem_is_stable_inside_its_range_and_counts_up_per_export() {
        assert_eq!(server_id(None, 0), SERVER_ID_DEFAULT);
        assert_eq!(server_id(None, 2), SERVER_ID_DEFAULT + 2);
        let a = server_id(Some("staging"), 0);
        assert_eq!(a, server_id(Some("staging"), 0), "stable");
        assert!(
            (SERVER_ID_BASE..SERVER_ID_BASE + SERVER_ID_SPAN).contains(&a),
            "{a}"
        );
        assert_eq!(server_id(Some("staging"), 1), a + 1);
        assert_ne!(a, server_id(Some("prod"), 0));
    }

    /// Every bucket kind (`--gcs-bucket`, `--s3-bucket`, `--azure-container`) puts a `-o` CDC scaffold under the file's stem.
    #[test]
    fn every_bucket_kind_puts_a_named_cdc_scaffold_under_its_stem() {
        let info = make_table(vec![col("id", "bigint")]);
        let kinds = [
            InitYamlDestination {
                gcs_bucket: Some("b".into()),
                ..Default::default()
            },
            InitYamlDestination {
                s3_bucket: Some("b".into()),
                ..Default::default()
            },
            InitYamlDestination {
                azure: Some(crate::init::InitAzureTarget {
                    container: "b".into(),
                    account: "a".into(),
                    endpoint: None,
                }),
                ..Default::default()
            },
        ];
        let places: Vec<Vec<String>> = kinds
            .into_iter()
            .map(|dest| {
                let dest = InitYamlDestination {
                    cdc_name_stem: Some("staging".into()),
                    ..dest
                };
                let yaml = generate_config(
                    &info,
                    "postgresql://u@localhost/db",
                    &crate::init::SourceProvenance::Inline,
                    &dest,
                    Some("cdc"),
                    None,
                )
                .unwrap();
                let places: Vec<String> = names_and_places(&yaml)
                    .into_iter()
                    .map(|(_, p)| p)
                    .collect();
                assert!(
                    !places.is_empty() && places.iter().all(|p| p.contains("staging/")),
                    "{places:?} not under the stem:\n{yaml}"
                );
                places
            })
            .collect();
        assert!(
            places.windows(2).all(|w| w[0] == w[1]),
            "one prefix per bucket kind: {places:?}"
        );
    }

    /// `-o staging.yaml` names the stream objects after the file.
    #[test]
    fn a_cdc_scaffold_names_its_slot_and_server_id_from_the_output_file() {
        let info = make_table(vec![col("id", "bigint")]);
        let named = InitYamlDestination {
            cdc_name_stem: Some("staging".into()),
            ..Default::default()
        };
        let render = |url: &str, dest: &InitYamlDestination| {
            generate_config(
                &info,
                url,
                &crate::init::SourceProvenance::Inline,
                dest,
                Some("cdc"),
                None,
            )
            .unwrap()
        };
        let pg = render("postgresql://u@localhost/db", &named);
        assert!(
            pg.contains(&format!(
                "slot: {}",
                slot_name(Some("staging"), &info.table)
            )),
            "{pg}"
        );
        assert!(!pg.contains("one per cluster"), "{pg}");
        let my = render("mysql://u@localhost/db", &named);
        assert!(
            my.contains(&format!("server_id: {}", server_id(Some("staging"), 0))),
            "{my}"
        );
        let stdout = render(
            "postgresql://u@localhost/db",
            &InitYamlDestination::default(),
        );
        assert!(
            stdout.contains(&format!("slot: {}", slot_name(None, &info.table))),
            "{stdout}"
        );
        assert!(stdout.contains("one per cluster"), "{stdout}");
    }

    #[test]
    fn cdc_mode_scaffolds_cdc_block_not_batch() {
        let info = make_table(vec![col("id", "bigint"), decimal_col("amount", 18, 2)]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "mysql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(yaml.contains("mode: cdc"), "got:\n{yaml}");
        assert!(yaml.contains("    cdc:"), "cdc block missing:\n{yaml}");
        assert!(yaml.contains("checkpoint:"), "got:\n{yaml}");
        assert!(yaml.contains("server_id:"), "got:\n{yaml}");
        assert!(
            !yaml.contains("meta_columns"),
            "cdc must not emit meta_columns:\n{yaml}"
        );
        assert!(
            !yaml.contains("cursor_column"),
            "cdc must not emit cursor_column:\n{yaml}"
        );
        assert!(yaml.contains("amount: decimal(18,2)"), "got:\n{yaml}");
    }

    #[test]
    fn time_window_mode_scaffolds_time_column_and_days_window() {
        let info = make_table(vec![col("id", "bigint"), col("updated_at", "timestamp")]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            Some("time_window"),
            None,
        )
        .unwrap();
        assert!(yaml.contains("mode: time_window"), "got:\n{yaml}");
        assert!(
            yaml.contains("time_column: updated_at"),
            "time_window must scaffold time_column:\n{yaml}"
        );
        assert!(
            yaml.contains("days_window:"),
            "time_window must scaffold days_window:\n{yaml}"
        );
        let parsed: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(&yaml).expect("scaffold must be valid YAML");
        assert_eq!(
            parsed["exports"][0]["mode"].as_str(),
            Some("time_window"),
            "got:\n{yaml}"
        );
    }

    /// A CDC scaffold written to `-o <stem>.yaml` names its checkpoint and its destination after the stem, per table and for a whole schema, so two configs of one source never share either.
    #[test]
    fn a_cdc_scaffold_names_its_checkpoint_and_destination_after_the_output_file() {
        let t = |name: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: name.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![pk("id", "bigint")],
        };
        let staging = InitYamlDestination {
            cdc_name_stem: Some("staging".into()),
            ..Default::default()
        };
        let bucket = |stem: Option<&str>| InitYamlDestination {
            cdc_name_stem: stem.map(str::to_string),
            gcs_bucket: Some("b".into()),
            ..Default::default()
        };
        let one = |dest: &InitYamlDestination| {
            generate_config(
                &t("orders"),
                "mysql://u:p@localhost/app",
                &crate::init::SourceProvenance::Inline,
                dest,
                Some("cdc"),
                None,
            )
            .unwrap()
        };
        let named = one(&staging);
        assert!(
            named.contains("checkpoint: ./cdc/staging_orders.ckpt "),
            "{named}"
        );
        assert!(
            named.contains("path: ./output/staging/orders_cdc/"),
            "{named}"
        );
        assert!(
            one(&bucket(Some("staging"))).contains("prefix: exports/staging/orders_cdc/"),
            "{}",
            one(&bucket(Some("staging")))
        );
        let plain = one(&InitYamlDestination::default());
        assert!(plain.contains("checkpoint: ./cdc/orders.ckpt "), "{plain}");
        assert!(plain.contains("path: ./output/orders_cdc/"), "{plain}");
        assert!(one(&bucket(None)).contains("prefix: exports/orders_cdc/"));
        let schema = |dest: &InitYamlDestination| {
            generate_schema_config(
                &[t("orders"), t("invoices")],
                "mysql://u:p@localhost/app",
                &crate::init::SourceProvenance::Inline,
                "MySQL database \"app\"",
                dest,
                Some("cdc"),
                None,
            )
            .unwrap()
        };
        let named = schema(&staging);
        assert!(
            named.contains("checkpoint: ./cdc/staging_app_cdc.ckpt "),
            "{named}"
        );
        assert!(named.contains("path: ./output/staging/cdc/"), "{named}");
        assert!(schema(&bucket(Some("staging"))).contains("prefix: staging/cdc/"));
        let plain = schema(&InitYamlDestination::default());
        assert!(plain.contains("checkpoint: ./cdc/app_cdc.ckpt "), "{plain}");
        assert!(plain.contains("path: ./output/cdc/"), "{plain}");
        let oracle = |dest: &InitYamlDestination| {
            cdc_multiplex_export_lines(
                &[t("orders"), t("invoices")],
                SourceType::Oracle,
                dest,
                &mut ScaffoldDecisions::default(),
            )
            .join("\n")
        };
        let named = oracle(&staging);
        assert!(
            named.contains("checkpoint: ./cdc/staging_app_cdc.ckpt "),
            "{named}"
        );
        let plain = oracle(&InitYamlDestination::default());
        assert!(plain.contains("checkpoint: ./cdc/app_cdc.ckpt "), "{plain}");
    }

    /// The whole-schema PostgreSQL stream names its one slot after the `-o` stem, and keeps the default `rivet_public_cdc` (marked one per cluster) without one.
    #[test]
    fn a_whole_schema_postgres_stream_names_its_slot_from_the_output_file() {
        let t = |name: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "public".into(),
            table: name.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![pk("id", "bigint")],
        };
        let render = |dest: &InitYamlDestination| {
            generate_schema_config(
                &[t("orders"), t("invoices")],
                "postgresql://rivet:rivet@localhost/app",
                &crate::init::SourceProvenance::Inline,
                "PostgreSQL schema \"public\"",
                dest,
                Some("cdc"),
                None,
            )
            .unwrap()
        };
        let named = render(&InitYamlDestination {
            cdc_name_stem: Some("staging".into()),
            ..Default::default()
        });
        assert!(named.contains("slot: rivet_staging_public_cdc "), "{named}");
        assert!(!named.contains("one per cluster"), "{named}");
        let stdout = render(&InitYamlDestination::default());
        assert!(stdout.contains("slot: rivet_public_cdc "), "{stdout}");
        assert!(stdout.contains("one per cluster"), "{stdout}");
    }

    #[test]
    fn whole_db_cdc_consolidates_into_one_tables_stream() {
        let orders = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: "orders".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![col("id", "bigint"), decimal_col("amount", 18, 2)],
        };
        let invoices = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: "invoices".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![col("id", "bigint"), decimal_col("total", 20, 4)],
        };
        let dest = InitYamlDestination::default();
        let yaml = generate_schema_config(
            &[orders, invoices],
            "mysql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"app\"",
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        assert_eq!(
            yaml.matches("mode: cdc").count(),
            1,
            "one consolidated cdc export expected:\n{yaml}"
        );
        assert!(
            yaml.contains("tables: [orders, invoices]"),
            "both tables in one stream:\n{yaml}"
        );
        assert_eq!(
            yaml.matches("server_id:").count(),
            1,
            "one server_id for the whole stream:\n{yaml}"
        );
        assert!(
            yaml.contains("\"orders.amount\": decimal(18,2)"),
            "qualified override for orders:\n{yaml}"
        );
        assert!(
            yaml.contains("\"invoices.total\": decimal(20,4)"),
            "qualified override for invoices:\n{yaml}"
        );
    }

    /// The consolidated stream's baseline is `backfill.
    #[test]
    fn whole_db_cdc_scaffold_quotes_a_table_named_like_a_yaml_scalar() {
        let pk = |name: &str, ty: &str| ColumnInfo {
            is_primary_key: true,
            ..col(name, ty)
        };
        let t = |name: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: name.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![pk("id", "bigint")],
        };
        let dest = InitYamlDestination::default();
        let yaml = generate_schema_config(
            &[t("null"), t("orders")],
            "mysql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"app\"",
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        let cfg = crate::config::Config::from_yaml(&yaml)
            .unwrap_or_else(|e| panic!("the scaffold must load: {e}\n{yaml}"));
        let stream = cfg
            .exports
            .iter()
            .find(|e| e.mode == crate::config::ExportMode::Cdc)
            .expect("one stream");
        assert_eq!(
            stream.tables.as_deref(),
            Some(&["null".to_string(), "orders".to_string()][..]),
            "{yaml}"
        );
        assert!(
            cfg.exports
                .iter()
                .any(|e| e.table.as_deref() == Some("null")),
            "the recipe reads the table literally named `null`:\n{yaml}"
        );
    }

    #[test]
    fn whole_db_cdc_scaffolds_a_backfill_recipe_per_table_not_a_snapshot_leg() {
        let pk = |name: &str, ty: &str| ColumnInfo {
            is_primary_key: true,
            ..col(name, ty)
        };
        let orders = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: "orders".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![pk("id", "bigint"), decimal_col("amount", 18, 2)],
        };
        let audit = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: "audit".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![col("note", "text")],
        };
        let dest = InitYamlDestination::default();
        let yaml = generate_schema_config(
            &[orders, audit],
            "mysql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"app\"",
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(
            !yaml.contains("initial: snapshot"),
            "the baseline is the recipes, not the single-stream snapshot leg:\n{yaml}"
        );
        assert!(yaml.contains("backfill: auto"), "{yaml}");
        assert_eq!(yaml.matches("mode: cdc").count(), 1, "one stream:\n{yaml}");

        let cfg = crate::config::Config::from_yaml(&yaml)
            .expect("the scaffold must be a config rivet accepts");
        let stream = cfg
            .exports
            .iter()
            .find(|e| e.mode == crate::config::ExportMode::Cdc)
            .expect("the cdc export");
        let pairs = crate::config::resolve_backfill(stream, &cfg.exports)
            .expect("every captured table pairs with exactly one recipe");
        let mut paired: Vec<&str> = pairs.iter().map(|(t, _)| t.as_str()).collect();
        paired.sort();
        assert_eq!(paired, vec!["audit", "orders"]);
        let recipe = |t: &str| crate::config::backfill_recipe_for(&pairs, t).expect("paired above");
        assert_eq!(
            recipe("orders").chunk_key_lead(),
            Some("id"),
            "a single-column PK reads by keyset, as init would scaffold the batch export"
        );
        assert_eq!(recipe("audit").mode, crate::config::ExportMode::Full);
        assert!(
            recipe("audit").table.is_some() && recipe("audit").query.is_none(),
            "a recipe reads by `table:`, never `query:`:\n{yaml}"
        );
    }

    /// A table whose name cannot be a `table:` shortcut (a hyphen here) cannot be a backfill recipe.
    #[test]
    fn whole_db_cdc_leaves_an_unshortcuttable_table_out_of_the_stream_and_says_so() {
        let pk = |name: &str, ty: &str| ColumnInfo {
            is_primary_key: true,
            ..col(name, ty)
        };
        let mk = |table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![pk("id", "bigint")],
        };
        let yaml = generate_schema_config(
            &[mk("orders"), mk("user-events"), mk("items")],
            "mysql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"app\"",
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(yaml.contains("# SKIPPED user-events"), "{yaml}");
        assert!(
            yaml.contains("tables: [orders, items]"),
            "the stream captures only the recipe-readable tables:\n{yaml}"
        );
        assert!(!yaml.contains("table: user-events"), "{yaml}");
        let cfg = crate::config::Config::from_yaml(&yaml)
            .expect("the scaffold must be a config rivet accepts");
        assert_eq!(cfg.exports.len(), 3, "two recipes + the stream");
    }

    /// The ungated-name skip comment names a collection for MongoDB and a plain table elsewhere.
    #[test]
    fn the_ungated_name_skip_comment_names_a_collection_only_on_mongo() {
        let info = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: "my-coll".into(),
            row_estimate: 1,
            total_bytes: None,
            columns: vec![],
        };
        let mut d = ScaffoldDecisions::default();
        let mongo = skip_ungated_name(&mut d, &info, SourceType::Mongo);
        assert!(mongo.contains("# SKIPPED collection my-coll:"), "{mongo}");
        let mysql = skip_ungated_name(&mut d, &info, SourceType::Mysql);
        assert!(mysql.contains("# SKIPPED my-coll:"), "{mysql}");
        assert!(!mysql.contains("collection"), "{mysql}");
    }

    /// A stamp the warehouse does not partition by gets no partition, on a table's own export (with a comment) and in a stream's `load.tables`; a table without the refusal keeps its own.
    #[test]
    fn a_refused_partition_column_leaves_a_note_and_no_partition() {
        use crate::types::{RivetType, SourceColumn, TimeUnit, TypeMapping};
        let dest = InitYamlDestination {
            bigquery_project: Some("proj".into()),
            bigquery_dataset: Some("ds".into()),
            gcs_bucket: Some("b".into()),
            ..Default::default()
        };
        let mk = |table: &str, unit: TimeUnit| {
            let timezone = None;
            let read = RivetType::Timestamp { unit, timezone };
            let source = SourceColumn::simple("created_at", "datetime2", false);
            let id = ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            };
            let made = ColumnInfo {
                delivered: Some(TypeMapping::from_source(&source, read)),
                ..col("created_at", "datetime2")
            };
            let mut info = TableInfo {
                cdc_capture_instance: None,
                hidden: false,
                cdc_unmineable: None,
                density: None,
                schema: "dbo".into(),
                table: table.into(),
                row_estimate: 100,
                total_bytes: None,
                columns: vec![id, made],
            };
            let guess = dest.partition_guess().expect("a warehouse is named");
            guess.mark(std::slice::from_mut(&mut info), crate::targets::partitions);
            info
        };
        let fine = mk("fine", TimeUnit::Nanosecond);
        let coarse = mk("coarse", TimeUnit::Microsecond);
        let stream = cdc_multiplex_load_lines(&[fine.clone(), coarse], &dest).join("\n");
        assert!(
            stream.contains("        coarse: { partition: { column: created_at"),
            "{stream}"
        );
        assert!(!stream.contains("fine: {"), "{stream}");
        assert!(cdc_multiplex_load_lines(std::slice::from_ref(&fine), &dest).is_empty());
        for mode in ["full", "incremental"] {
            let yaml = generate_schema_config(
                std::slice::from_ref(&fine),
                "sqlserver://rivet:rivet@localhost/app",
                &crate::init::SourceProvenance::Inline,
                "SQL Server database \"app\"",
                &dest,
                Some(mode),
                None,
            )
            .unwrap();
            assert!(
                yaml.contains("    # no partition by created_at: "),
                "{yaml}"
            );
            assert!(!yaml.contains("partition: {"), "{yaml}");
            crate::config::Config::from_yaml(&yaml).expect("a config rivet accepts");
        }
    }

    /// With BigQuery (day), ClickHouse (month) or Snowflake (day), the whole-DB scaffold's partition guesses sit where the LOAD reads them for a stream.
    #[test]
    fn whole_db_cdc_puts_each_tables_partition_where_the_load_reads_it() {
        let mk = |table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![
                ColumnInfo {
                    is_primary_key: true,
                    ..col("id", "bigint")
                },
                col("created_at", "datetime"),
            ],
        };
        use crate::config::load::{Granularity, PartitionForm};
        let bigquery = InitYamlDestination {
            bigquery_project: Some("proj".into()),
            bigquery_dataset: Some("ds".into()),
            gcs_bucket: Some("b".into()),
            ..Default::default()
        };
        let clickhouse = InitYamlDestination {
            clickhouse_url: Some("https://ch:8443".into()),
            clickhouse_database: Some("raw".into()),
            gcs_bucket: Some("b".into()),
            ..Default::default()
        };
        let snowflake = InitYamlDestination {
            snowflake: Some(crate::init::InitSnowflakeTarget {
                account: "a".into(),
                user: "u".into(),
                private_key_path: "/k.p8".into(),
                role: None,
                warehouse: "w".into(),
                database: "d".into(),
                schema: "s".into(),
                storage_integration: "i".into(),
            }),
            gcs_bucket: Some("b".into()),
            ..Default::default()
        };
        for (dest, want) in [
            (bigquery, Granularity::Day),
            (clickhouse, Granularity::Month),
            (snowflake, Granularity::Day),
        ] {
            for mode in [Some("cdc"), Some("incremental")] {
                let yaml = generate_schema_config(
                    &[mk("orders"), mk("items")],
                    "mysql://rivet:rivet@localhost/app",
                    &crate::init::SourceProvenance::Inline,
                    "MySQL database \"app\"",
                    &dest,
                    mode,
                    None,
                )
                .unwrap();
                let cfg = crate::config::Config::from_yaml(&yaml)
                    .expect("the scaffold must be a config rivet accepts");
                for table in ["orders", "items"] {
                    let export = cfg
                        .exports
                        .iter()
                        .find(|e| {
                            e.mode == crate::config::ExportMode::Cdc
                                || (mode != Some("cdc") && e.name == table)
                        })
                        .expect("the export that loads the table");
                    let spec =
                        crate::plan::load_settings::resolved_partition(&cfg, export, Some(table))
                            .unwrap_or_else(|| {
                                panic!("{table} has a partition where the load reads it:\n{yaml}")
                            });
                    assert!(
                        matches!(
                            spec.form,
                            PartitionForm::Column { ref column, granularity } if column == "created_at" && granularity == want
                        ),
                        "{mode:?} {table}: {spec:?}"
                    );
                }
                if mode == Some("cdc") {
                    assert!(
                        cfg.exports
                            .iter()
                            .filter(|e| e.mode != crate::config::ExportMode::Cdc)
                            .all(|e| e.load.is_none()),
                        "a recipe carries no `load:` block — the load never reads one:\n{yaml}"
                    );
                }
            }
        }
    }

    /// A MySQL schema whose every table fails the `table:` gate has no per-table fallback left.
    #[test]
    fn whole_db_cdc_on_mysql_of_only_ungated_tables_leaves_every_one_out_and_is_refused() {
        let mk = |table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            }],
        };
        let out = scaffold_schema(
            &[mk("2024_orders"), mk("2025_orders")],
            crate::init::source_type_of("mysql://rivet:rivet@localhost/app").unwrap(),
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"app\"",
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        assert_eq!(out.decisions.skipped, ["2024_orders", "2025_orders"]);
        assert!(!out.text.contains("mode: cdc"), "{}", out.text);
        let err = crate::init::refuse_nothing_exportable(&out.decisions, 2)
            .expect_err("every table left out");
        crate::error::assert_coded(&err, "RIVET_INIT_NOTHING_EXPORTABLE", 5);
    }

    /// PostgreSQL accepts only lowercase letters, digits and `_` in a slot name.
    #[test]
    fn a_mixed_case_table_scaffolds_a_lowercase_slot() {
        let info = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "sales".into(),
            table: "Orders".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            }],
        };
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("slot: rivet_orders") && !yaml.contains("rivet_Orders"),
            "{yaml}"
        );
    }

    /// A `#` inside brackets is text, and one after them, closed or unmatched, starts the comment.
    #[test]
    fn a_comment_starts_after_the_brackets_it_follows() {
        let at = |line| crate::init::yaml_scaffold::comment_split(line);
        assert_eq!(at("a: [1 # 2] # note"), Some(("a: [1 # 2] ", "note")));
        assert_eq!(at("a: 1] # note"), Some(("a: 1] ", "note")));
        assert_eq!(at("a: [1 # 2"), None);
    }

    /// The comment wrapper must not read a ` #` inside an engine's identifier quotes as a YAML comment.
    #[test]
    fn a_hash_inside_backticks_or_brackets_is_not_a_comment() {
        let long = " ".repeat(40);
        let mysql = format!("    query: SELECT `qty # ea`, `b`{long} FROM t");
        assert_eq!(comment_split(&mysql), None, "{mysql}");
        let mssql = format!("    query: SELECT [qty # ea], [b]{long} FROM t");
        assert_eq!(comment_split(&mssql), None, "{mssql}");
        let trailing = format!("    query: SELECT `qty # ea` FROM t{long} # a real comment");
        let (prefix, comment) = comment_split(&trailing).expect("the trailing comment");
        assert!(
            prefix.ends_with("FROM t") || prefix.ends_with(' '),
            "{prefix:?}"
        );
        assert_eq!(comment, "a real comment");
        assert!(wrap_comments(&format!("{mysql}\n")).contains("`qty # ea`, `b`"));
    }

    /// A recipe reads by `table:` when its name passes the shortcut gate.
    #[test]
    fn recipe_readability_and_mode_follow_the_engine_and_the_key() {
        let mk = |table: &str, cols: Vec<ColumnInfo>| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: cols,
        };
        let pk = |ty: &str| ColumnInfo {
            is_primary_key: true,
            ..col("id", ty)
        };
        assert!(recipe_readable(
            &mk("Orders", vec![pk("bigint")]),
            SourceType::Mysql
        ));
        assert!(!recipe_readable(
            &mk("Orders", vec![pk("bigint")]),
            SourceType::Postgres
        ));
        assert!(recipe_readable(
            &mk("orders", vec![pk("bigint")]),
            SourceType::Postgres
        ));
        assert!(!recipe_readable(
            &mk("2024_orders", vec![pk("bigint")]),
            SourceType::Mysql
        ));
        assert_eq!(recipe_mode(&mk("orders", vec![pk("uuid")])), "chunked");
        assert_eq!(recipe_mode(&mk("orders", vec![pk("bigint")])), "chunked");
        assert_eq!(recipe_mode(&mk("audit", vec![col("note", "text")])), "full");
    }

    /// The one-stream form is for `--mode cdc` over TWO OR MORE tables on MySQL or an all-`public` PostgreSQL schema.
    #[test]
    fn an_oracle_mixed_case_name_is_never_an_unquoted_table() {
        let mk = |schema: &str, table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: schema.into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![col("ID", "bigint")],
        };
        assert!(table_form_ok(&mk("RIVET", "ORDERS"), SourceType::Oracle));
        assert!(!table_form_ok(
            &mk("RIVET", "Orders_Mx"),
            SourceType::Oracle
        ));
        assert!(!table_form_ok(&mk("rivet", "ORDERS"), SourceType::Oracle));
        assert!(table_form_ok(&mk("dbo", "Orders_Mx"), SourceType::Mssql));
        assert!(!recipe_readable(
            &mk("RIVET", "Orders_Mx"),
            SourceType::Oracle
        ));
    }

    #[test]
    fn only_a_multi_table_cdc_scaffold_on_mysql_or_public_postgres_is_one_stream() {
        let mk = |schema: &str, table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: schema.into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            }],
        };
        let streams = |infos: &[TableInfo], url: &str, mode: Option<&str>| {
            generate_schema_config(
                infos,
                url,
                &crate::init::SourceProvenance::Inline,
                "x",
                &InitYamlDestination::default(),
                mode,
                None,
            )
            .unwrap()
            .matches("tables: [")
            .count()
        };
        let my = "mysql://u:p@h/app";
        let pg = "postgresql://u:p@h/db";
        assert_eq!(
            streams(&[mk("app", "a"), mk("app", "b")], my, Some("cdc")),
            1
        );
        assert_eq!(
            streams(&[mk("app", "a"), mk("app", "b")], my, None),
            0,
            "batch"
        );
        assert_eq!(streams(&[mk("app", "a")], my, Some("cdc")), 0, "one table");
        assert_eq!(
            streams(&[mk("public", "a"), mk("public", "b")], pg, Some("cdc")),
            1
        );
        assert_eq!(
            streams(&[mk("sales", "a"), mk("sales", "b")], pg, Some("cdc")),
            0
        );
        assert_eq!(
            streams(
                &[mk("dbo", "a"), mk("dbo", "b")],
                "mssql://u:p@h/db",
                Some("cdc")
            ),
            0,
            "SQL Server keeps per-table capture instances"
        );
    }

    /// A `public` schema with NO recipe-readable table (every name CamelCase on PostgreSQL.
    #[test]
    fn whole_db_cdc_with_no_readable_table_falls_back_to_the_per_table_scaffold() {
        let mk = |table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "public".into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            }],
        };
        let yaml = generate_schema_config(
            &[mk("Orders"), mk("Items")],
            "postgresql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            "PostgreSQL schema \"public\"",
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(
            !yaml.contains("backfill: auto"),
            "no recipe can exist, so no baseline claim:\n{yaml}"
        );
        assert!(
            !yaml.contains("tables: ["),
            "no consolidated stream over nothing:\n{yaml}"
        );
        assert_eq!(
            yaml.matches("mode: cdc").count(),
            2,
            "one per-table cdc export each:\n{yaml}"
        );
    }

    #[test]
    fn decimal_with_precision_emits_override() {
        let info = make_table(vec![col("id", "bigint"), decimal_col("amount", 18, 2)]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(yaml.contains("    columns:"), "columns block missing");
        assert!(
            yaml.contains("      amount: decimal(18,2)"),
            "decimal override missing:\n{yaml}"
        );
        assert!(
            !yaml.contains("id:"),
            "non-decimal column must not appear in columns block"
        );
    }

    #[test]
    fn unbounded_decimal_emits_default_with_review_marker() {
        let info = make_table(vec![col("id", "bigint"), unbounded_col("price")]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("# NOTE: some exports use default decimal"),
            "header NOTE missing:\n{yaml}"
        );
        assert!(
            yaml.contains("      price: decimal(38,18)  # REVIEW:"),
            "default decimal with REVIEW missing:\n{yaml}"
        );
    }

    #[test]
    fn no_decimal_columns_no_columns_block() {
        let info = make_table(vec![col("id", "bigint"), col("label", "text")]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            !yaml.contains("    columns:"),
            "columns block must not appear:\n{yaml}"
        );
    }

    fn chunked_table(rows: i64, cols: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "public".into(),
            table: "events".into(),
            row_estimate: rows,
            total_bytes: None,
            columns: cols,
        }
    }

    #[test]
    fn chunked_large_table_emits_parquet_block() {
        let info = chunked_table(
            2_000_000,
            vec![
                col("id", "bigint"),
                col("name", "text"),
                col("ts", "timestamptz"),
            ],
        );
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("    parquet:"),
            "parquet block must be emitted for chunked large table:\n{yaml}"
        );
        assert!(
            yaml.contains("      row_group_strategy: auto"),
            "auto strategy must be present:\n{yaml}"
        );
        assert!(
            yaml.contains("      target_row_group_mb: 128"),
            "128 MB target expected for narrow table:\n{yaml}"
        );
    }

    #[test]
    fn wide_table_suggests_smaller_row_group_mb() {
        let info = chunked_table(
            5_000_000,
            vec![
                col("id", "bigint"),
                col("body", "text"),
                col("raw_html", "text"),
                col("metadata", "jsonb"),
                col("extra", "json"),
                col("notes", "text"),
            ],
        );
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("      target_row_group_mb: 64"),
            "wide table (≥5 text/json cols) must suggest 64 MB:\n{yaml}"
        );
    }

    #[test]
    fn small_full_mode_table_has_no_parquet_block() {
        let info = make_table(vec![col("id", "bigint"), col("label", "text")]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            !yaml.contains("    parquet:"),
            "small full-mode table must not emit parquet block:\n{yaml}"
        );
    }

    #[test]
    fn full_mode_pg_emits_table_shortcut_not_select_query() {
        let info = make_table(vec![col("id", "bigint"), col("name", "text")]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("    table: payments"),
            "full-mode PG export should emit `table:` shortcut:\n{yaml}"
        );
        assert!(
            !yaml.contains("    query: >"),
            "explicit SELECT block should be replaced by `table:`:\n{yaml}"
        );
        assert!(
            !yaml.contains("SELECT id"),
            "no enumerated SELECT for the table-shortcut form:\n{yaml}"
        );
    }

    #[test]
    fn full_mode_pg_non_public_schema_emits_qualified_table() {
        let info = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "billing".into(),
            table: "invoices".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![col("id", "bigint")],
        };
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("    table: billing.invoices"),
            "qualified table name expected for non-public schema:\n{yaml}"
        );
    }

    #[test]
    fn full_mode_mysql_keeps_select_query_form() {
        let info = make_table(vec![col("id", "bigint"), col("name", "text")]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "mysql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("    query: >"),
            "MySQL full-mode should keep the explicit SELECT form:\n{yaml}"
        );
        assert!(
            !yaml.contains("    table: "),
            "no `table:` shortcut for MySQL:\n{yaml}"
        );
    }

    #[test]
    fn chunked_mode_keeps_select_query_form() {
        let id = ColumnInfo {
            is_indexed: true,
            ..col("id", "bigint")
        };
        let info = chunked_table(2_000_000, vec![id, col("name", "text")]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("    query: >"),
            "chunked mode should preserve explicit SELECT:\n{yaml}"
        );
        assert!(
            !yaml.contains("    table: "),
            "no `table:` shortcut for chunked mode:\n{yaml}"
        );
    }

    use proptest::strategy::Strategy as _;

    const HOSTILE_TABLES: &[&str] = &[
        "t",
        "nl\n      tab",
        "nl\ntab",
        "nl\nevil: 1",
        "cr\r\nlf",
        "sep\u{2028}ls\u{2029}ps",
        "nel\u{85}x",
        "bom\u{FEFF}x",
        "tab\tname",
        "dq\"quote",
        "bs\\n",
        "bt`tick",
        "br]acket",
        "co: lon",
        "hash # x",
        " lead",
        "trail ",
        "- dash",
        "a'b",
    ];

    const HOSTILE_ENGINES: &[(&str, &str, &str)] = &[
        ("postgres", "postgresql://u:p@h/d", "audit"),
        ("mysql", "mysql://u:p@h/d", "db"),
        ("mssql", "sqlserver://u:p@h/d", "dbo"),
        ("oracle", "oracle://u:p@h/d", "OWNER"),
    ];

    const HOSTILE_COLUMN: &str = "c\nd: \"x\" #y";
    const HOSTILE_DECIMAL: &str = "amt\n  \"q\": 1";
    const HOSTILE_STAMP: &str = "upd\nevil: 1\nated_at";

    fn hostile_table(table: &str, schema: &str, hostile_columns: bool) -> TableInfo {
        if !hostile_columns {
            let mut info = make_table(vec![
                ColumnInfo {
                    is_primary_key: true,
                    ..col("id", "bigint")
                },
                col("name", "text"),
                ColumnInfo {
                    numeric_precision: Some(10),
                    numeric_scale: Some(2),
                    ..col("amt", "numeric")
                },
                col("updated_at", "timestamp"),
            ]);
            info.schema = schema.into();
            info.table = table.into();
            info.row_estimate = 200_000;
            return info;
        }
        let mut info = make_table(vec![
            ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            },
            col(HOSTILE_COLUMN, "text"),
            ColumnInfo {
                numeric_precision: Some(10),
                numeric_scale: Some(2),
                ..col(HOSTILE_DECIMAL, "numeric")
            },
            col(HOSTILE_STAMP, "timestamp"),
        ]);
        info.schema = schema.into();
        info.table = table.into();
        info.row_estimate = 200_000;
        info
    }

    fn quote_for(engine: &str, part: &str) -> String {
        match engine {
            "mysql" => format!("`{}`", part.replace('`', "``")),
            "mssql" => format!("[{}]", part.replace(']', "]]")),
            _ => format!("\"{}\"", part.replace('"', "\"\"")),
        }
    }

    fn expected_query(engine: &str, schema: &str, info: &TableInfo) -> String {
        let cols: Vec<String> = info
            .columns
            .iter()
            .map(|c| quote_for(engine, &c.name))
            .collect();
        let table = quote_for(engine, &info.table);
        let relation = if engine == "mysql" {
            table
        } else {
            format!("{}.{table}", quote_for(engine, schema))
        };
        format!("SELECT {} FROM {relation}", cols.join(", "))
    }

    fn top_level_keys(doc: &serde_yaml_ng::Value) -> Vec<String> {
        let mut keys: Vec<String> = doc
            .as_mapping()
            .expect("the scaffold is a mapping")
            .keys()
            .map(|k| k.as_str().unwrap_or("?").to_string())
            .collect();
        keys.sort();
        keys
    }

    /// A catalog name with a line break, quote or indicator in it scaffolds the relation it names, on every engine and mode.
    #[test]
    fn a_hostile_catalog_name_is_scaffolded_as_the_relation_it_names() {
        let dest = InitYamlDestination::default();
        for (engine, url, schema) in HOSTILE_ENGINES {
            let benign = generate_config(
                &hostile_table("t", schema, false),
                url,
                &crate::init::SourceProvenance::Inline,
                &dest,
                Some("full"),
                None,
            )
            .unwrap();
            let want_keys =
                top_level_keys(&serde_yaml_ng::from_str(&benign).expect("benign scaffold parses"));
            for (table, hostile_columns) in [false, true]
                .into_iter()
                .flat_map(|h| HOSTILE_TABLES.iter().map(move |t| (t, h)))
            {
                for mode in [
                    None,
                    Some("full"),
                    Some("chunked"),
                    Some("incremental"),
                    Some("time_window"),
                    Some("cdc"),
                ] {
                    let info = hostile_table(table, schema, hostile_columns);
                    let yaml = generate_config(
                        &info,
                        url,
                        &crate::init::SourceProvenance::Inline,
                        &dest,
                        mode,
                        None,
                    )
                    .unwrap();
                    let at = format!(
                        "{engine} {table:?} hostile_columns={hostile_columns} {mode:?}\n{yaml}"
                    );
                    let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&yaml)
                        .unwrap_or_else(|e| panic!("the scaffold must parse ({e}): {at}"));
                    assert_eq!(top_level_keys(&doc), want_keys, "{at}");
                    let exports = doc["exports"].as_sequence().cloned().unwrap_or_default();
                    if mode == Some("cdc") && *table != "t" {
                        assert!(exports.is_empty(), "{at}");
                        continue;
                    }
                    let e = exports
                        .iter()
                        .find(|e| e["mode"].as_str() == Some("cdc"))
                        .unwrap_or(&exports[0]);
                    let backfill = e["cdc"]["backfill"].is_string();
                    assert_eq!(exports.len(), 1 + usize::from(backfill), "{at}");
                    if mode != Some("cdc") {
                        assert_eq!(e["name"].as_str(), Some(*table), "{at}");
                    }
                    if let Some(q) = e["query"].as_str() {
                        assert_eq!(
                            q.trim_end().to_string(),
                            expected_query(engine, schema, &info),
                            "{at}"
                        );
                    }
                    if mode == Some("incremental") && e["query"].is_string() {
                        assert_eq!(
                            e["cursor_column"].as_str(),
                            info.chosen_cursor_column().as_deref(),
                            "{at}"
                        );
                    }
                    if let Some(cols) = e["columns"].as_mapping() {
                        assert_eq!(cols.contains_key(HOSTILE_DECIMAL), hostile_columns, "{at}");
                    }
                }
            }
        }
    }

    /// A hash, quote or bracket inside a name never lets the comment wrapper re-flow a long query.
    #[test]
    fn a_hash_inside_a_name_never_rewraps_the_query() {
        let dest = InitYamlDestination::default();
        for (engine, url, schema) in HOSTILE_ENGINES {
            let mut info = make_table(vec![
                ColumnInfo {
                    is_primary_key: true,
                    ..col("id", "bigint")
                },
                col("w]]b # w", "text"),
                col("x'y # z", "text"),
                col("`q # r", "text"),
                col("p\"r # s", "text"),
                col(
                    "a_very_long_column_name_that_pushes_the_select_list_past_the_wrap_width",
                    "text",
                ),
            ]);
            info.schema = (*schema).into();
            info.table = "wide".into();
            info.row_estimate = 200_000;
            let yaml = generate_config(
                &info,
                url,
                &crate::init::SourceProvenance::Inline,
                &dest,
                Some("incremental"),
                None,
            )
            .unwrap();
            let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&yaml)
                .unwrap_or_else(|e| panic!("the scaffold must parse ({e}): {engine}\n{yaml}"));
            let e = &doc["exports"][0];
            assert_eq!(
                e["query"].as_str().map(str::trim_end),
                Some(expected_query(engine, schema, &info).as_str()),
                "{engine}\n{yaml}"
            );
        }
    }

    /// A declared scale past the precision or below zero is written as the decimal that holds its values, for a table and for a stream, and as nothing when none does.
    #[test]
    fn a_decimal_override_holds_every_value_of_the_declared_type() {
        let declared = [
            (18, 2, Some("decimal(18,2)")),
            (76, 76, Some("decimal(76,76)")),
            (77, 2, None),
            (5, 7, Some("decimal(7,7)")),
            (2, 38, Some("decimal(38,38)")),
            (38, 39, None),
            (5, -2, Some("decimal(7,0)")),
            (36, -2, Some("decimal(38,0)")),
            (36, -3, None),
        ];
        for (p, s, want) in declared {
            let info = make_table(vec![decimal_col("amount", p, s)]);
            let of = |lines: Vec<String>, key: &str| {
                let got = want.map(|d| vec!["    columns:".into(), format!("      {key}: {d}")]);
                assert_eq!(lines, got.unwrap_or_default(), "numeric({p},{s})");
            };
            of(decimal_override_lines(&info), "amount");
            let stream = format!("\"{}.amount\"", info.table);
            of(cdc_multiplex_column_lines(&[info]), &stream);
        }
    }

    /// A decimal override key is the column it names, whatever indicator, space or line break the name holds.
    #[test]
    fn a_decimal_override_key_is_exactly_the_column_it_names() {
        let names = [
            "#tag",
            "x ",
            " x",
            "&a x",
            "*a",
            "!t",
            "- a",
            "? a",
            "a: b",
            "a #b",
            "|",
            ">",
            "%d",
            "@a",
            "`a",
            "{a}",
            "[a]",
            "a,b",
            "1",
            "1.5",
            "true",
            "null",
            "~",
            "a\tb",
            "a\u{85}b",
            "a\u{2028}b",
            "a\u{feff}b",
            "amt\n  \"q\": 1",
        ];
        let dest = InitYamlDestination::default();
        for (engine, url, schema) in HOSTILE_ENGINES {
            for name in names {
                for bounded in [true, false] {
                    for mode in [None, Some("chunked"), Some("incremental")] {
                        let mut info = make_table(vec![
                            ColumnInfo {
                                is_primary_key: true,
                                ..col("id", "bigint")
                            },
                            ColumnInfo {
                                numeric_precision: bounded.then_some(10),
                                numeric_scale: bounded.then_some(2),
                                ..col(name, "numeric")
                            },
                            col("updated_at", "timestamp"),
                        ]);
                        info.schema = (*schema).into();
                        info.table = "orders".into();
                        info.row_estimate = 200_000;
                        let yaml = generate_config(
                            &info,
                            url,
                            &crate::init::SourceProvenance::Inline,
                            &dest,
                            mode,
                            None,
                        )
                        .unwrap();
                        let at = format!("{engine} {name:?} bounded={bounded} {mode:?}\n{yaml}");
                        let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&yaml)
                            .unwrap_or_else(|e| panic!("the scaffold must parse ({e}): {at}"));
                        let cols = doc["exports"][0]["columns"]
                            .as_mapping()
                            .unwrap_or_else(|| panic!("no columns override: {at}"));
                        let keys: Vec<&str> = cols.keys().filter_map(|k| k.as_str()).collect();
                        assert_eq!(keys, [name], "{at}");
                    }
                }
            }
        }
    }

    /// A name with no line break or non-printable character keeps the three-line folded `query:` block exactly.
    #[test]
    fn a_name_without_a_line_break_keeps_the_folded_query_block() {
        let dest = InitYamlDestination::default();
        for (engine, url, schema) in HOSTILE_ENGINES {
            for table in ["Orders", "order items", "t-1", "q\"uote", "h#sh", "a: b"] {
                let info = hostile_table(table, schema, false);
                let yaml = generate_config(
                    &info,
                    url,
                    &crate::init::SourceProvenance::Inline,
                    &dest,
                    Some("full"),
                    None,
                )
                .unwrap();
                let want = expected_query(engine, schema, &info);
                let (select, from) = want.split_once(" FROM ").unwrap();
                let block = format!("    query: >\n      {select}\n      FROM {from}\n");
                assert!(yaml.contains(&block), "{engine} {table:?}\n{yaml}");
            }
        }
    }

    /// A whole-database CDC stream keys each decimal override by the exact `<table>.<column>` it names.
    #[test]
    fn a_hostile_column_name_keys_its_stream_override_exactly() {
        let dest = InitYamlDestination::default();
        let infos = [
            hostile_table("orders", "db", true),
            hostile_table("items", "db", true),
        ];
        let yaml = generate_schema_config(
            &infos,
            "mysql://u:p@h/d",
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"x\ny: z\"",
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        let doc: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(&yaml).unwrap_or_else(|e| panic!("must parse ({e}):\n{yaml}"));
        let stream = doc["exports"]
            .as_sequence()
            .unwrap()
            .iter()
            .find(|e| e["mode"].as_str() == Some("cdc"))
            .expect("the stream export");
        let cols = stream["columns"].as_mapping().expect("columns");
        for table in ["orders", "items"] {
            assert!(
                cols.contains_key(format!("{table}.{HOSTILE_DECIMAL}")),
                "{yaml}"
            );
        }
        assert_eq!(top_level_keys(&doc), ["exports", "source"], "{yaml}");
    }

    proptest::proptest! {
        /// Any text quoted as a YAML scalar parses back to itself, line breaks and non-printable characters included.
        #[test]
        fn any_text_quoted_for_yaml_parses_back_to_itself(
            s in proptest::collection::vec(
                proptest::prop_oneof![
                    proptest::char::any(),
                    proptest::sample::select(vec![
                        '\n', '\r', '\u{85}', '\u{2028}', '\u{2029}', '\u{feff}',
                        '"', '\\', ' ', ':', '#', '\t',
                    ]),
                ],
                0..10,
            )
            .prop_map(|v| v.into_iter().collect::<String>())
        ) {
            for quoted in [yaml_double_quote(&s), yaml_quote_if_needed(&s)] {
                let doc: serde_yaml_ng::Value =
                    serde_yaml_ng::from_str(&format!("k: {quoted}")).expect("parses");
                proptest::prop_assert_eq!(doc["k"].as_str(), Some(s.as_str()));
            }
        }
    }
}

/// What the scaffold DECIDED for a table, as data rather than as YAML text.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DecidedStrategy {
    pub mode: String,
    /// Finer than `mode:` — both keyset and range are `mode: chunked`.
    pub kind: &'static str,
    pub key_column: Option<String>,
    pub chunk_size: Option<i64>,
}

pub(crate) fn decided_strategy(
    info: &crate::init::TableInfo,
    mode_override: Option<&str>,
    keyset_form: bool,
) -> DecidedStrategy {
    let mode = mode_override
        .map(str::to_string)
        .unwrap_or_else(|| info.suggest_mode().to_string());
    let mode = if mode == "chunked" && chunk_key_missing(info, keyset_form) {
        "full".to_string()
    } else {
        mode
    };
    match mode.as_str() {
        "chunked" => {
            let size = to_i64(info.suggest_chunk_size());
            if let Some(pk) = info.keysettable_pk_column().filter(|_| keyset_form) {
                DecidedStrategy {
                    mode,
                    kind: "keyset",
                    key_column: Some(pk.to_string()),
                    chunk_size: Some(size),
                }
            } else {
                DecidedStrategy {
                    mode,
                    kind: "range",
                    key_column: info.best_chunk_column().map(str::to_string),
                    chunk_size: Some(size),
                }
            }
        }
        "incremental" => DecidedStrategy {
            kind: "incremental",
            key_column: info.chosen_cursor_column(),
            chunk_size: None,
            mode,
        },
        _ => DecidedStrategy {
            kind: "full",
            key_column: None,
            chunk_size: None,
            mode,
        },
    }
}

#[cfg(test)]
mod load_block_tests {
    use crate::init::yaml_scaffold::tests;

    use super::*;

    /// The `load:` block appears only when a warehouse was NAMED, and it carries the values an operator is expected to review rather than a silent default.
    #[test]
    fn the_load_block_is_written_only_when_a_warehouse_is_named() {
        let bare = InitYamlDestination {
            gcs_bucket: Some("b".into()),
            gcs_credentials_file: None,
            s3_bucket: None,
            s3_region: None,
            bigquery_project: None,
            bigquery_dataset: None,
            clickhouse_url: None,
            clickhouse_database: None,
            clickhouse_user: None,
            snowflake: None,
            cdc_name_stem: None,
            azure: None,
        };
        assert!(
            load_block_lines(&bare, true, None, &mut ScaffoldDecisions::default()).is_empty(),
            "no warehouse named, no load block"
        );

        let named = InitYamlDestination {
            bigquery_project: Some("p".into()),
            bigquery_dataset: Some("d".into()),
            ..bare
        };
        let block =
            load_block_lines(&named, true, None, &mut ScaffoldDecisions::default()).join("\n");
        for want in [
            "load:",
            "  target: bigquery",
            "  project: p",
            "  dataset: d",
            "  pk: auto",
            "  layout: base_buffer",
        ] {
            assert!(block.contains(want), "missing `{want}` in:\n{block}");
        }
        assert!(
            block.contains("Review every value"),
            "the block says it is a guess: {block}"
        );

        let overwriting =
            load_block_lines(&named, false, None, &mut ScaffoldDecisions::default()).join("\n");
        assert!(
            !overwriting.contains("layout:"),
            "no delta, no layout key: {overwriting}"
        );
        assert!(
            overwriting.contains("--mode incremental"),
            "it names the way to the compaction cycle: {overwriting}"
        );
    }

    /// A ClickHouse scaffold names its endpoint, database and user, and promises no compaction.
    #[test]
    fn a_clickhouse_load_block_carries_its_connection_and_no_layout() {
        let dest = InitYamlDestination {
            gcs_bucket: Some("b".into()),
            clickhouse_url: Some("https://ch:8443".into()),
            clickhouse_database: Some("raw".into()),
            clickhouse_user: Some("loader".into()),
            ..Default::default()
        };
        let block =
            load_block_lines(&dest, true, None, &mut ScaffoldDecisions::default()).join("\n");
        for want in [
            "  target: clickhouse",
            "  url: https://ch:8443",
            "  database: raw",
            "  user: loader",
            "  password_env: CLICKHOUSE_PASSWORD",
            "  pk: auto",
        ] {
            assert!(block.contains(want), "missing `{want}` in:\n{block}");
        }
        assert!(
            !block.contains("layout:") && !block.contains("partition"),
            "{block}"
        );
    }

    /// A Snowflake scaffold carries the five values the loader requires, writes no `layout:` (a base and a buffer are the default for a mode that takes deltas), and the generated file parses into a Snowflake target with exactly those values.
    #[test]
    fn a_snowflake_load_block_carries_its_key_pair_login_and_parses_into_the_target() {
        let dest = InitYamlDestination {
            gcs_bucket: Some("my-bucket".into()),
            snowflake: Some(crate::init::InitSnowflakeTarget {
                account: "myorg-acct".into(),
                user: "RIVET".into(),
                private_key_path: "/keys/rivet.p8".into(),
                role: Some("LOADER".into()),
                warehouse: "COMPUTE_WH".into(),
                database: "ANALYTICS".into(),
                schema: "PUBLIC".into(),
                storage_integration: "MY_GCS_INT".into(),
            }),
            ..Default::default()
        };
        let info = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            table: "orders".into(),
            ..tests::make_table(vec![
                tests::pk("id", "bigint"),
                tests::col("created_at", "timestamp"),
                tests::col("updated_at", "timestamp"),
            ])
        };
        for mode in ["full", "incremental", "cdc"] {
            let s = scaffold_table(
                &info,
                crate::init::source_type_of("postgresql://u:p@localhost/db").unwrap(),
                &crate::init::SourceProvenance::Inline,
                &dest,
                Some(mode),
                None,
            )
            .unwrap();
            let yaml = &s.text;
            let takes_deltas = mode != "full";
            assert!(
                s.decisions.has_load && s.decisions.compacts == takes_deltas,
                "{mode}:\n{yaml}"
            );
            assert!(yaml.contains("Review every value"), "{mode}:\n{yaml}");
            assert!(
                !yaml.contains("\n  layout:"),
                "{mode}: base_buffer is the default on Snowflake and is not written:\n{yaml}"
            );
            assert_eq!(
                yaml.contains("# layout: base_buffer is the default here"),
                takes_deltas,
                "{mode}: the default is explained exactly where deltas are taken:\n{yaml}"
            );
            let cfg = crate::config::Config::from_yaml(yaml)
                .unwrap_or_else(|e| panic!("{mode}: the scaffold must load: {e:#}\n{yaml}"));
            let load = cfg.load.as_ref().expect("a load: block");
            assert_eq!(
                load.target,
                crate::config::load::LoadTarget::Snowflake {
                    account: "myorg-acct".into(),
                    user: "RIVET".into(),
                    private_key_path: "/keys/rivet.p8".into(),
                    role: Some("LOADER".into()),
                    warehouse: "COMPUTE_WH".into(),
                    database: "ANALYTICS".into(),
                    schema: "PUBLIC".into(),
                    storage_integration: "MY_GCS_INT".into(),
                },
                "{mode}:\n{yaml}"
            );
            assert!(load.cleanup_source, "{mode}");
            assert!(load.target.compacts(), "{mode}");
            let export = cfg
                .exports
                .iter()
                .find(|e| e.mode == crate::config::ExportMode::Cdc)
                .unwrap_or(&cfg.exports[0]);
            assert_eq!(
                crate::plan::load_settings::resolved_layout(&cfg, export, None)
                    == crate::plan::load_settings::CdcLayout::BaseAndBuffer,
                takes_deltas,
                "{mode}:\n{yaml}"
            );
            assert_eq!(
                export.destination.destination_type,
                crate::config::DestinationType::Gcs,
                "{mode}"
            );
            assert!(load.target.reads_from(export.destination.destination_type));
            if mode == "cdc" {
                continue;
            }
            let spec = crate::plan::load_settings::resolved_partition(&cfg, export, None)
                .unwrap_or_else(|| panic!("{mode}: a partition guess:\n{yaml}"));
            assert!(
                matches!(
                    spec.form,
                    crate::config::load::PartitionForm::Column { ref column, granularity }
                        if column == "created_at"
                            && granularity == crate::config::load::Granularity::Day
                ),
                "{mode}: {spec:?}"
            );
        }
    }

    /// A CDC stream with no baseline (a table named `snapshot`) cannot start a base on Snowflake, so the scaffold writes `layout.
    #[test]
    fn a_snowflake_cdc_scaffold_without_a_baseline_writes_log_view_and_loads() {
        let dest = InitYamlDestination {
            gcs_bucket: Some("my-bucket".into()),
            snowflake: Some(crate::init::InitSnowflakeTarget {
                account: "myorg-acct".into(),
                user: "RIVET".into(),
                private_key_path: "/keys/rivet.p8".into(),
                role: None,
                warehouse: "WH".into(),
                database: "DB".into(),
                schema: "PUBLIC".into(),
                storage_integration: "INT".into(),
            }),
            ..Default::default()
        };
        let info = TableInfo {
            cdc_capture_instance: None,
            table: "snapshot".into(),
            ..tests::make_table(vec![tests::pk("id", "bigint")])
        };
        let s = scaffold_table(
            &info,
            crate::init::source_type_of("postgresql://u:p@localhost/db").unwrap(),
            &crate::init::SourceProvenance::Inline,
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(
            s.decisions.cdc_without_baseline && !s.decisions.compacts,
            "{}",
            s.text
        );
        assert!(s.text.contains("\n  layout: log_view"), "{}", s.text);
        let cfg = crate::config::Config::from_yaml(&s.text)
            .unwrap_or_else(|e| panic!("the scaffold must load: {e:#}\n{}", s.text));
        assert_eq!(
            crate::plan::load_settings::resolved_layout(&cfg, &cfg.exports[0], None),
            crate::plan::load_settings::CdcLayout::LogAndView
        );
    }

    /// An Oracle CDC stream cannot load into Snowflake.
    #[test]
    fn a_snowflake_scaffold_of_an_oracle_cdc_stream_has_no_load_block() {
        let dest = InitYamlDestination {
            gcs_bucket: Some("b".into()),
            snowflake: Some(crate::init::InitSnowflakeTarget::default()),
            ..Default::default()
        };
        let mut d = ScaffoldDecisions::default();
        let lines = load_block_lines(&dest, true, Some(crate::config::SourceType::Oracle), &mut d);
        assert!(d.load_refused && !d.has_load, "{lines:?}");
        assert!(
            lines.iter().any(|l| l.starts_with(NO_LOAD_BLOCK)),
            "{lines:?}"
        );
    }
}

#[cfg(test)]
mod init_baseline_tests {
    use super::*;
    use crate::init::ColumnInfo;
    use crate::init::yaml_scaffold::tests::{col, make_table, pk};

    /// The table every case below varies: one key column and an update stamp.
    fn keyed_table(schema: &str, table: &str, rows: i64) -> TableInfo {
        TableInfo {
            schema: schema.into(),
            table: table.into(),
            row_estimate: rows,
            ..make_table(vec![
                ColumnInfo {
                    key_position: Some(1),
                    ..pk("id", "bigint")
                },
                col("updated_at", "timestamp"),
            ])
        }
    }

    /// A BigQuery load target, so the scaffold carries a top-level `load:` block.
    fn warehouse() -> InitYamlDestination {
        InitYamlDestination {
            bigquery_project: Some("p".into()),
            bigquery_dataset: Some("d".into()),
            ..Default::default()
        }
    }

    /// The scaffold of one table in `mode` against `url`, loaded through the config loader.
    fn one_table(
        url: &str,
        info: &TableInfo,
        mode: &str,
        dest: &InitYamlDestination,
    ) -> (String, crate::config::Config) {
        let yaml = generate_config(
            info,
            url,
            &crate::init::SourceProvenance::Inline,
            dest,
            Some(mode),
            None,
        )
        .unwrap();
        let cfg = crate::config::Config::from_yaml(&yaml)
            .unwrap_or_else(|e| panic!("the scaffold must load: {e:#}\n{yaml}"));
        (yaml, cfg)
    }

    /// An incremental `query:` export loaded into a warehouse names its key in its own `load:` block, so a load against any state resolves it.
    #[test]
    fn an_incremental_query_export_declares_the_key_init_read() {
        for url in [
            "postgresql://u:p@h/db",
            "mysql://u:p@h/db",
            "sqlserver://u:p@h/db",
            "oracle://u:p@h/db",
        ] {
            let (yaml, cfg) = one_table(
                url,
                &keyed_table("public", "orders", 1000),
                "incremental",
                &warehouse(),
            );
            let export = &cfg.exports[0];
            assert!(export.query.is_some(), "{url}: a query: export\n{yaml}");
            let declared = export.load.as_ref().and_then(|l| l.pk.clone());
            assert_eq!(
                declared,
                Some(crate::config::load::KeyColumns::Columns(vec!["id".into()])),
                "{url}: the export carries its key\n{yaml}"
            );
        }
    }

    /// The declared key is the source key in key order, not the order the columns sit in the table.
    #[test]
    fn the_declared_key_follows_the_source_key_order() {
        let at = |name: &str, place| ColumnInfo {
            key_position: Some(place),
            ..pk(name, "bigint")
        };
        let info = TableInfo {
            table: "orders".into(),
            row_estimate: 1000,
            ..make_table(vec![at("a", 2), at("b", 1), col("updated_at", "timestamp")])
        };
        let (yaml, cfg) = one_table("postgresql://u:p@h/db", &info, "incremental", &warehouse());
        let declared = cfg.exports[0].load.as_ref().and_then(|l| l.pk.clone());
        assert_eq!(
            declared,
            Some(crate::config::load::KeyColumns::Columns(vec![
                "b".into(),
                "a".into()
            ])),
            "{yaml}"
        );
    }

    /// Where no key was read, or no warehouse is loaded, or the mode takes no delta load, the export carries no `load:` block of its own.
    #[test]
    fn an_export_without_a_read_key_or_a_delta_load_declares_none() {
        let keyed = keyed_table("public", "orders", 1000);
        let unread = TableInfo {
            columns: keyed
                .columns
                .iter()
                .map(|c| ColumnInfo {
                    key_position: None,
                    ..c.clone()
                })
                .collect(),
            ..keyed.clone()
        };
        let cases: [(&TableInfo, &str, InitYamlDestination); 5] = [
            (&unread, "incremental", warehouse()),
            (&keyed, "incremental", InitYamlDestination::default()),
            (&keyed, "full", warehouse()),
            (&keyed, "chunked", warehouse()),
            (&keyed, "time_window", warehouse()),
        ];
        for (info, mode, dest) in cases {
            let (yaml, cfg) = one_table("postgresql://u:p@h/db", info, mode, &dest);
            let own = cfg.exports[0].load.as_ref().and_then(|l| l.pk.clone());
            assert_eq!(own, None, "{mode}:\n{yaml}");
        }
    }

    /// One MySQL or PostgreSQL table that can be paged gets the recipe-and-stream shape a pair of tables gets.
    #[test]
    fn a_one_table_cdc_scaffold_reads_its_baseline_through_a_paged_recipe() {
        for (url, schema) in [
            ("mysql://u:p@h/db", "db"),
            ("postgresql://u:p@h/db", "public"),
        ] {
            let (yaml, cfg) = one_table(
                url,
                &keyed_table(schema, "orders", 5_000_000),
                "cdc",
                &InitYamlDestination::default(),
            );
            assert!(!yaml.contains("initial: snapshot"), "{url}:\n{yaml}");
            assert!(yaml.contains("backfill: auto"), "{url}:\n{yaml}");
            let stream = cfg
                .exports
                .iter()
                .find(|e| e.mode == crate::config::ExportMode::Cdc)
                .expect("the cdc export");
            let pairs = crate::config::resolve_backfill(stream, &cfg.exports)
                .unwrap_or_else(|e| panic!("{url}: the recipe pairs: {e}\n{yaml}"));
            let recipe = crate::config::backfill_recipe_for(&pairs, "orders").expect("paired");
            assert_eq!(recipe.chunk_key_lead(), Some("id"), "{url}:\n{yaml}");
            assert!(recipe.table.is_some() && recipe.query.is_none(), "{yaml}");
        }
    }

    /// A one-table schema scaffold in CDC mode pages its baseline, a two-table one does not take the sole-table shape.
    #[test]
    fn a_schema_scaffold_of_one_table_takes_the_sole_table_baseline() {
        let one = scaffold_schema(
            &[keyed_table("public", "orders", 5_000_000)],
            crate::init::source_type_of("postgresql://u:p@h/db").unwrap(),
            &crate::init::SourceProvenance::Inline,
            "s",
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(one.text.contains("backfill: auto"), "{}", one.text);
        assert!(!one.text.contains("initial: snapshot"), "{}", one.text);
    }

    /// A one-table CDC scaffold that cannot be paged, or sits on another engine, keeps its single `initial.
    #[test]
    fn a_one_table_cdc_scaffold_keeps_its_snapshot_where_no_recipe_applies() {
        let unpageable = TableInfo {
            table: "audit".into(),
            ..make_table(vec![col("note", "text")])
        };
        let keyed = keyed_table("public", "orders", 5_000_000);
        let other_schema = TableInfo {
            schema: "sales".into(),
            ..keyed.clone()
        };
        let cases: [(&str, &TableInfo); 6] = [
            ("mysql://u:p@h/db", &unpageable),
            ("postgresql://u:p@h/db", &unpageable),
            ("sqlserver://u:p@h/db", &keyed),
            ("oracle://u:p@h/db", &keyed),
            ("mongodb://u:p@h/db", &keyed),
            ("postgresql://u:p@h/db", &other_schema),
        ];
        for (url, info) in cases {
            let (yaml, cfg) = one_table(url, info, "cdc", &InitYamlDestination::default());
            assert!(yaml.contains("initial: snapshot"), "{url}:\n{yaml}");
            assert!(!yaml.contains("backfill:"), "{url}:\n{yaml}");
            assert_eq!(cfg.exports.len(), 1, "{url}:\n{yaml}");
        }
    }
}

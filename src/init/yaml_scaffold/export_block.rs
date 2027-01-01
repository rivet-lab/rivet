//! The export block of one table in its mode.

use crate::config::{SourceType, export_name_for};
use crate::init::partition::PartitionPick;
use crate::init::yaml_scaffold::cdc_export::cdc_export_lines;
use crate::init::yaml_scaffold::cdc_names::cdc_ident;
use crate::init::yaml_scaffold::decimals::decimal_override_lines;
use crate::init::yaml_scaffold::decisions::ScaffoldDecisions;
use crate::init::yaml_scaffold::destination::destination_scaffold;
use crate::init::yaml_scaffold::parallel::{suggest_parallel, suggest_row_group_mb};
use crate::init::yaml_scaffold::recipe::{
    qualified_table_of, quote_ident, quote_relation, recipe_mode, sole_table_recipe_baseline,
    table_form_ok, table_shortcut_shape_ok,
};
use crate::init::yaml_scaffold::skipped::{skip_line, skip_ungated_name};
use crate::init::yaml_scaffold::strategy::chunk_key_missing;
use crate::init::yaml_scaffold::yaml_text::{
    is_yaml_special, one_line_comment, yaml_double_quote, yaml_quote_if_needed,
};
use crate::init::{InitYamlDestination, TableInfo, TableStrategy};
use crate::tuning::memory::{estimate_peak_rss_mb, per_worker_rss_mb};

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

/// Marker left where a delta mode needs a cursor and no timestamp column exists.
pub(crate) const INIT_CURSOR_REVIEW_MARKER: &str = "REVIEW: no timestamp column detected";

/// Marks an incremental export whose cursor does not move when a row is updated.
pub(super) const INIT_INSERT_ONLY_MARKER: &str = "NOTE: insert-only cursor";

/// Marks a forced `chunked` export written as `full` because the table has no key to page by.
pub(super) const INIT_NO_CHUNK_KEY_MARKER: &str = "NOTE: no chunk key";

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

/// What the exported table is to its config: one table of several, the only one, or the baseline recipe of a stream.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TableRole {
    OneOfMany,
    SoleTable,
    Recipe,
}

/// The export block of one table; `(ordinal, ident)` is its place among the CDC exports and its name there.
pub(super) fn export_block_lines(
    info: &TableInfo,
    source_type: SourceType,
    dest: &InitYamlDestination,
    mode_override: Option<&str>,
    role: TableRole,
    (ordinal, ident): (usize, Option<&str>),
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    let recipe = role == TableRole::Recipe;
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
            role == TableRole::SoleTable,
            (ordinal, ident),
            d,
        );
    }

    let mut lines = vec![format!(
        "  - name: {}",
        yaml_quote_if_needed(&export_name_for(&info.table))
    )];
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
            TableRole::Recipe,
            (0, None),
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

#[cfg(test)]
mod tests {
    use crate::config::{SourceType, export_name_for};
    use crate::init::yaml_scaffold::decisions::ScaffoldDecisions;
    use crate::init::yaml_scaffold::export_block::{TableRole, export_block_lines};
    use crate::init::yaml_scaffold::generate_config;
    use crate::init::yaml_scaffold::test_support::{
        HOSTILE_DECIMAL, HOSTILE_ENGINES, chunked_table, col, hostile_table, keyed_table,
        make_table, one_table, pk, scaffold, top_level_keys, warehouse,
    };
    use crate::init::{ColumnInfo, InitYamlDestination, TableInfo, TableStrategy};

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
                    TableRole::OneOfMany,
                    (0, None),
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
                TableRole::OneOfMany,
                (0, None),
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
        "a/b",
        "/a",
        ".a",
        "a..b",
    ];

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

    /// A catalog name with a line break, quote or indicator in it scaffolds the relation it names in a config rivet accepts, on every engine and mode.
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
                    crate::config::Config::from_yaml(&yaml)
                        .unwrap_or_else(|e| panic!("rivet refuses what init wrote ({e:#}): {at}"));
                    let e = exports
                        .iter()
                        .find(|e| e["mode"].as_str() == Some("cdc"))
                        .unwrap_or(&exports[0]);
                    let backfill = e["cdc"]["backfill"].is_string();
                    assert_eq!(exports.len(), 1 + usize::from(backfill), "{at}");
                    if mode != Some("cdc") {
                        let name = export_name_for(table);
                        assert_eq!(e["name"].as_str(), Some(name.as_str()), "{at}");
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
}

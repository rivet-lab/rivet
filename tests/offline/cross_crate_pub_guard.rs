//! Cross-crate `pub` items of each extracted crate under `crates/`: rustc reports no unused `pub` item, so every one must be named outside its crate or pinned in `PUB_UNNAMED_OUTSIDE` (ADR-0044 steps 1 and 2, ADR-0042 *What the crate graph does not hold*).

use std::collections::BTreeSet;
use std::path::Path;

/// The trees outside the extracted crates that may name their items: the `rivet` crate, its tests, benches and fuzz targets.
const OUTSIDE: &[&str] = &["src", "tests", "benches", "fuzz", "examples"];

/// `pub` items of an extracted crate that no file outside it names, as (`file::item`, dated reason). Shrink-only.
const PUB_UNNAMED_OUTSIDE: &[(&str, &str)] = &[
    // ratchet-pin: core-pub-unnamed (review 2027-02-01) strings
    (
        "crates/rivet-config/src/config/cdc.rs::AutoWord",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` variant exposes it (`CdcBackfill::Auto`)",
    ),
    (
        "crates/rivet-config/src/config/cdc.rs::CdcBackfill",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` field exposes it (`CdcExportConfig::backfill`)",
    ),
    (
        "crates/rivet-config/src/config/export.rs::SettleConfig",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` field exposes it (`ExportConfig::settle`)",
    ),
    (
        "crates/rivet-config/src/config/export.rs::chunk_dense",
        "2026-12-16: a field the compiler keeps `pub` because `plan::build` and the `preflight` tests builds the struct by a literal with `..`, which names only the fields it sets",
    ),
    (
        "crates/rivet-config/src/config/export.rs::query_as_written",
        "2026-12-16: a field the compiler keeps `pub` because `plan::build` and the `preflight` tests builds the struct by a literal with `..`, which names only the fields it sets",
    ),
    (
        "crates/rivet-config/src/config/export.rs::query_file",
        "2026-12-16: a field the compiler keeps `pub` because `plan::build` and the `preflight` tests builds the struct by a literal with `..`, which names only the fields it sets",
    ),
    (
        "crates/rivet-config/src/config/format.rs::CompressionProfile",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` field exposes it (`ExportConfig::compression_profile`)",
    ),
    (
        "crates/rivet-config/src/config/load.rs::LoadOverride",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` field exposes it (`ExportConfig::load`)",
    ),
    (
        "crates/rivet-config/src/journal.rs::JournalEntry",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` field and methods exposes it (`RunJournal::entries`, `RunJournal::files` and the other readers)",
    ),
    (
        "crates/rivet-config/src/tuning/profile.rs::ResourceSummary",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` method exposes it (`SourceTuning::resource_summary`)",
    ),
    (
        "crates/rivet-config/src/tuning/profile.rs::max_value_mb",
        "2026-12-16: a field the compiler keeps `pub` because `tests/live` (`TuningConfig`) builds the struct by a literal with `..`, which names only the fields it sets",
    ),
    (
        "crates/rivet-core/src/error.rs::CONFIG_COLUMN_OVERRIDE_CASE",
        "2026-12-14: a code of the registry `codes::ALL`, raised inside rivet-core only",
    ),
    (
        "crates/rivet-core/src/error.rs::CONFIG_COLUMN_OVERRIDE_TYPE_INVALID",
        "2026-12-14: a code of the registry `codes::ALL`, raised inside rivet-core only",
    ),
    (
        "crates/rivet-core/src/error.rs::CONFIG_CURSOR_COLUMN_CASE",
        "2026-12-14: a code of the registry `codes::ALL`, raised inside rivet-core only",
    ),
    (
        "crates/rivet-core/src/error.rs::SOURCE_STATEMENT_TIMEOUT",
        "2026-12-14: a code of the registry `codes::ALL`, raised inside rivet-core only",
    ),
    (
        "crates/rivet-core/src/gcp_auth.rs::ServiceAccountKey",
        "2026-12-14: the payload of the pub `AdcCredentials::ServiceAccount`, which rivet matches without naming it",
    ),
    (
        "crates/rivet-core/src/gcp_auth.rs::UserCredentials",
        "2026-12-14: the payload of the pub `AdcCredentials::User`, which rivet matches without naming it",
    ),
    (
        "crates/rivet-core/src/sql/dialect.rs::CapFloors",
        "2026-12-14: the return type of `cap_floors`, whose fields the batch controller reads without naming the type",
    ),
    (
        "crates/rivet-core/src/types/delivery.rs::bit_string",
        "2026-12-14: the canonical renderer of `TextForm::BitString` (ADR-0038) that renderer_locality_guard requires; no engine delivers the form yet",
    ),
    (
        "crates/rivet-core/src/types/delivery.rs::time_of_day_offset",
        "2026-12-14: the canonical renderer of `TextForm::TimeOfDayOffset` (ADR-0038) that renderer_locality_guard requires; no engine delivers the form yet",
    ),
    (
        "crates/rivet-core/src/types/mod.rs::TargetDelivery",
        "2026-12-14: the `types` re-export of the return type of `TargetOutcome::deliver_to`",
    ),
    (
        "crates/rivet-core/src/types/mod.rs::bit_string",
        "2026-12-14: the `types` re-export of the canonical renderer pinned at `delivery.rs::bit_string`",
    ),
    (
        "crates/rivet-core/src/types/mod.rs::time_of_day_offset",
        "2026-12-14: the `types` re-export of the canonical renderer pinned at `delivery.rs::time_of_day_offset`",
    ),
    (
        "crates/rivet-core/src/types/outcome.rs::TargetDelivery",
        "2026-12-14: the return type of `TargetOutcome::deliver_to`, which rivet calls without naming the type",
    ),
    (
        "crates/rivet-core/src/types/target.rs::DuckType",
        "2026-12-14: the payload of the pub `TargetType::DuckDb`, which rivet matches without naming it",
    ),
    (
        "crates/rivet-core/src/url_text.rs::Authority",
        "2026-12-14: the return type of `url_text::authority`, whose fields rivet reads without naming the type",
    ),
    (
        "crates/rivet-source/src/source/cdc/value.rs::FixRefusal",
        "2026-12-17: a type the compiler keeps `pub` because a used `pub` method exposes it (`MysqlCellFix::apply_with` and `CellRefusal::refused`, called by `pipeline::cdc::sink`)",
    ),
    (
        "crates/rivet-source/src/source/mssql/mod.rs::MssqlCdcProbe",
        "2026-12-17: a type the compiler keeps `pub` because a used `pub` method exposes it (`MssqlSource::cdc_health`, read by `preflight::cdc_health`)",
    ),
    (
        "crates/rivet-source/src/source/postgres/cdc.rs::Domains",
        "2026-12-17: a type the compiler keeps `pub` because a used `pub` function exposes it (`parse_test_decoding`, called by `fuzz`)",
    ),
    (
        "crates/rivet-state/src/state/copy.rs::CopyReport",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` function exposes it (`state::copy::copy_sqlite_to_postgres`)",
    ),
    (
        "crates/rivet-state/src/state/mod.rs::ShapeWarning",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` method exposes it (`StateStore::detect_shape_drift`; the re-export of the type)",
    ),
    (
        "crates/rivet-state/src/state/run_status_store.rs::RunStatusRow",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` method exposes it (`StateStore::recent_run_status`)",
    ),
    (
        "crates/rivet-state/src/state/shape.rs::ShapeWarning",
        "2026-12-16: a type the compiler keeps `pub` because a used `pub` method exposes it (`StateStore::detect_shape_drift`)",
    ),
]; // ratchet-pin: end

/// Whether `attrs` hold `#[cfg(test)]`: such an item is compiled only for rivet-core's own unit tests.
fn test_only(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|a| {
        a.path().is_ident("cfg") && a.parse_args::<syn::Ident>().is_ok_and(|i| i == "test")
    })
}

/// Whether `attrs` hold `#[macro_export]`.
fn exported(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|a| a.path().is_ident("macro_export"))
}

/// Whether `vis` is a plain `pub`.
fn public(vis: &syn::Visibility) -> bool {
    matches!(vis, syn::Visibility::Public(_))
}

/// The names a `pub use` tree binds.
fn use_leaves(tree: &syn::UseTree, out: &mut Vec<String>) {
    match tree {
        syn::UseTree::Path(p) => use_leaves(&p.tree, out),
        syn::UseTree::Name(n) => out.push(n.ident.to_string()),
        syn::UseTree::Rename(r) => out.push(r.rename.to_string()),
        syn::UseTree::Group(g) => g.items.iter().for_each(|t| use_leaves(t, out)),
        syn::UseTree::Glob(_) => {}
    }
}
/// The names of the `pub` items, `pub` associated items, `pub` fields and exported macros among `items` and the items a macro invocation among them declares, `#[cfg(test)]` ones left out.
/// The names of the `pub` items, `pub` associated items, `pub` fields and exported macros among `items`, `#[cfg(test)]` ones left out.
fn pub_names(items: &[syn::Item], out: &mut Vec<String>) {
    for item in items {
        if let syn::Item::Fn(f) = item
            && public(&f.vis)
            && !test_only(&f.attrs)
        {
            out.push(f.sig.ident.to_string());
        }
        if let syn::Item::Const(c) = item
            && public(&c.vis)
            && !test_only(&c.attrs)
        {
            out.push(c.ident.to_string());
        }
        if let syn::Item::Static(st) = item
            && public(&st.vis)
            && !test_only(&st.attrs)
        {
            out.push(st.ident.to_string());
        }
        if let syn::Item::Type(t) = item
            && public(&t.vis)
            && !test_only(&t.attrs)
        {
            out.push(t.ident.to_string());
        }
        if let syn::Item::Trait(t) = item
            && public(&t.vis)
            && !test_only(&t.attrs)
        {
            out.push(t.ident.to_string());
        }
        if let syn::Item::Enum(e) = item
            && public(&e.vis)
            && !test_only(&e.attrs)
        {
            out.push(e.ident.to_string());
        }
        if let syn::Item::Struct(st) = item
            && public(&st.vis)
            && !test_only(&st.attrs)
        {
            out.push(st.ident.to_string());
            out.extend(
                st.fields
                    .iter()
                    .filter(|f| public(&f.vis))
                    .filter_map(|f| f.ident.as_ref().map(ToString::to_string)),
            );
        }
        if let syn::Item::Use(u) = item
            && public(&u.vis)
            && !test_only(&u.attrs)
        {
            use_leaves(&u.tree, out);
        }
        if let syn::Item::Mod(m) = item
            && !test_only(&m.attrs)
            && let Some((_, inner)) = &m.content
        {
            pub_names(inner, out);
        }
        if let syn::Item::Impl(imp) = item
            && !test_only(&imp.attrs)
            && imp.trait_.is_none()
        {
            for member in &imp.items {
                if let syn::ImplItem::Fn(f) = member
                    && public(&f.vis)
                    && !test_only(&f.attrs)
                {
                    out.push(f.sig.ident.to_string());
                }
                if let syn::ImplItem::Const(c) = member
                    && public(&c.vis)
                    && !test_only(&c.attrs)
                {
                    out.push(c.ident.to_string());
                }
            }
        }
        if let syn::Item::Macro(m) = item
            && exported(&m.attrs)
            && let Some(name) = &m.ident
        {
            out.push(name.to_string());
        }
        if let syn::Item::Macro(m) = item
            && m.ident.is_none()
            && !test_only(&m.attrs)
            && let Ok(body) = syn::parse2::<syn::File>(m.mac.tokens.clone())
        {
            pub_names(&body.items, out);
        }
    }
}

/// Every identifier token of `tokens`, groups included.
fn idents_of(tokens: proc_macro2::TokenStream, out: &mut BTreeSet<String>) {
    for tree in tokens {
        match tree {
            proc_macro2::TokenTree::Ident(i) => {
                out.insert(i.to_string().trim_start_matches("r#").to_string());
            }
            proc_macro2::TokenTree::Group(g) => idents_of(g.stream(), out),
            proc_macro2::TokenTree::Punct(_) | proc_macro2::TokenTree::Literal(_) => {}
        }
    }
}

/// The identifiers of one source text: its tokens, comments and literals left out; a text that does not lex is read word by word.
fn names_in(text: &str, out: &mut BTreeSet<String>) {
    match text.parse::<proc_macro2::TokenStream>() {
        Ok(tokens) => idents_of(tokens, out),
        Err(_) => out.extend(
            text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .filter(|w| !w.is_empty())
                .map(str::to_string),
        ),
    }
}

/// `file::item` for every `pub` item of `core` (repo-relative path, text) whose name `outside` never holds, sorted.
fn unnamed(core: &[(String, String)], outside: &BTreeSet<String>) -> Vec<String> {
    let mut found = Vec::new();
    for (rel, text) in core {
        let file = syn::parse_file(text).unwrap_or_else(|e| panic!("{rel} does not parse: {e}"));
        let mut names = Vec::new();
        pub_names(&file.items, &mut names);
        found.extend(
            names
                .into_iter()
                .filter(|n| !outside.contains(n))
                .map(|n| format!("{rel}::{n}")),
        );
    }
    found.sort();
    found.dedup();
    found
}

/// Every new unnamed item, every stale or malformed pin.
fn verdict(found: &[String], pinned: &[(&str, &str)]) -> Vec<String> {
    let mut errors = Vec::new();
    if pinned.windows(2).any(|w| w[0].0 >= w[1].0) {
        errors.push("PUB_UNNAMED_OUTSIDE must be sorted and free of duplicates".to_string());
    }
    for (item, reason) in pinned {
        let dated = reason
            .split_once(": ")
            .is_some_and(|(d, _)| d.len() == 10 && d.chars().filter(|c| *c == '-').count() == 2);
        if !dated {
            errors.push(format!(
                "PUB_UNNAMED_OUTSIDE row `{item}`: the reason starts with `YYYY-MM-DD: `"
            ));
        }
    }
    for item in found {
        if !pinned.iter().any(|(p, _)| p == item) {
            errors.push(format!(
                "{item}: a `pub` item of an extracted crate that nothing outside it names: make it `pub(crate)`, \
                 or pin it in PUB_UNNAMED_OUTSIDE with a dated reason"
            ));
        }
    }
    for (item, _) in pinned {
        if !found.iter().any(|f| f == item) {
            errors.push(format!(
                "stale PUB_UNNAMED_OUTSIDE row `{item}`: it is named outside its crate or no longer `pub`, delete its row"
            ));
        }
    }
    errors
}

/// Every `.rs` file under the repo-relative `dir`, as (repo-relative path, text).
fn files_under(repo: &Path, dir: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let root = repo.join(dir);
    if root.is_dir() {
        super::module_layer_guard::read_rust_files(repo, &root, &mut out);
    }
    out
}

#[test]
fn every_pub_item_of_each_extracted_crate_is_named_outside_it_or_pinned() {
    let repo = super::nonvacuity::repo_root();
    let crates: Vec<String> = super::module_layer_guard::src_roots()
        .into_iter()
        .filter(|r| r.starts_with("crates/"))
        .collect();
    super::nonvacuity::require_enumerated(
        crates.len(),
        3,
        "extracted crates under crates/",
        "src_roots no longer lists crates/",
    );
    let mut found = Vec::new();
    for src in &crates {
        let inside = files_under(&repo, src);
        let mut outside = BTreeSet::new();
        let mut read = 0;
        let others = crates.iter().filter(|c| *c != src).map(String::as_str);
        for dir in OUTSIDE.iter().copied().chain(others) {
            for (_, text) in files_under(&repo, dir) {
                names_in(&text, &mut outside);
                read += 1;
            }
        }
        super::nonvacuity::require_enumerated(
            read,
            500,
            &format!("files outside {src}"),
            "OUTSIDE no longer reads the tree",
        );
        let mut every = 0;
        for (rel, text) in &inside {
            let mut names = Vec::new();
            pub_names(
                &syn::parse_file(text)
                    .unwrap_or_else(|e| panic!("{rel} does not parse: {e}"))
                    .items,
                &mut names,
            );
            every += names.len();
        }
        super::nonvacuity::require_enumerated(
            every,
            30,
            &format!("pub items of {src}"),
            "pub_names no longer reads the crate",
        );
        found.extend(unnamed(&inside, &outside));
    }
    found.sort();
    for item in &found {
        println!("crate-pub-unnamed | {item}");
    }
    assert_eq!(verdict(&found, PUB_UNNAMED_OUTSIDE).join("\n"), "");
}

#[test]
fn an_unnamed_pub_item_is_reported_and_test_items_crate_items_and_named_ones_are_not() {
    let core = vec![(
        "crates/rivet-core/src/low.rs".to_string(),
        "pub fn used() {}\npub fn lonely() {}\npub(crate) fn inner() {}\n#[cfg(test)]\npub fn helper() {}\n\
         pub struct S { pub named: u8, pub unread: u8 }\nimpl S { pub fn method(&self) {} }\n\
         pub use inner_mod::{Kept, Renamed as Alias};\n#[macro_export]\nmacro_rules! m { () => {} }\n"
            .to_string(),
    )];
    let mut outside = BTreeSet::new();
    names_in(
        "fn f() { low::used(); let s: S = x; s.named; s.method(); Kept; m!(); } // lonely\nconst T: &str = \"unread\";",
        &mut outside,
    );
    assert_eq!(
        unnamed(&core, &outside),
        vec![
            "crates/rivet-core/src/low.rs::Alias",
            "crates/rivet-core/src/low.rs::lonely",
            "crates/rivet-core/src/low.rs::unread",
        ]
    );
    let found = unnamed(&core, &outside);
    assert_eq!(
        verdict(
            &found,
            &[
                ("crates/rivet-core/src/low.rs::Alias", "2026-12-14: x"),
                ("crates/rivet-core/src/low.rs::gone", "2026-12-14: x"),
                ("crates/rivet-core/src/low.rs::lonely", "no date"),
            ]
        ),
        vec![
            "PUB_UNNAMED_OUTSIDE row `crates/rivet-core/src/low.rs::lonely`: the reason starts with `YYYY-MM-DD: `",
            "crates/rivet-core/src/low.rs::unread: a `pub` item of an extracted crate that nothing outside it names: \
             make it `pub(crate)`, or pin it in PUB_UNNAMED_OUTSIDE with a dated reason",
            "stale PUB_UNNAMED_OUTSIDE row `crates/rivet-core/src/low.rs::gone`: it is named outside its crate or no \
             longer `pub`, delete its row",
        ]
    );
}

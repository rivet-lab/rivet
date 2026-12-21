//! The type probe of one export: its resolver units and their mappings, read on an open source connection.

use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::source;
use crate::types::ColumnOverrides;
use crate::types::narrowing::downgrade_narrowing_overrides;

/// The `(table, query)` units one export resolves to for type resolution.
pub fn report_units(
    export: &ExportConfig,
    config_dir: &std::path::Path,
    params: Option<&std::collections::HashMap<String, String>>,
) -> Result<Vec<(Option<String>, String)>> {
    match export.multiplex_tables() {
        Some(tables) => tables
            .iter()
            .map(|t| {
                crate::source::cdc::validate_table_ident(t)?;
                Ok((Some(t.clone()), format!("SELECT * FROM {t}")))
            })
            .collect(),
        None => Ok(vec![(None, export.resolve_query(config_dir, params)?)]),
    }
}

/// [`refuse_override_wire_mismatch`] on the caller's open source connection.
pub fn refuse_override_wire_mismatch_on(
    src: &mut dyn source::Source,
    config: &Config,
    export: &ExportConfig,
    column_overrides: &ColumnOverrides,
    config_dir: &std::path::Path,
    params: Option<&std::collections::HashMap<String, String>>,
) -> Result<()> {
    if column_overrides.is_empty() {
        return Ok(());
    }
    for (table, query) in report_units(export, config_dir, params)? {
        let overrides = unit_overrides(export, table.as_deref(), column_overrides);
        if is_stream(export) {
            source::cdc::stream_override_refusal(
                config.source.source_type,
                src,
                &query,
                &overrides,
            )?;
            continue;
        }
        source::refuse_override_wire_mismatch(src, config.source.source_type, &query, &overrides)?;
    }
    Ok(())
}

/// Whether the export's types are the CDC change-event builder's, not the batch reader's.
pub fn is_stream(export: &ExportConfig) -> bool {
    export.mode == crate::config::ExportMode::Cdc
}

/// The `columns:` overrides that apply to ONE resolver unit.
pub fn unit_overrides(
    export: &ExportConfig,
    table: Option<&str>,
    all: &ColumnOverrides,
) -> ColumnOverrides {
    crate::types::overrides_for_unit(all, table.or(export.table.as_deref()))
}

/// The columns the source declares finer than a microsecond: of `relation` by the catalog, of `query` by its description when there is no relation.
pub fn finer_than_microsecond_of(
    src: &mut dyn source::Source,
    relation: Option<&str>,
    query: &str,
    export: &str,
) -> Vec<String> {
    let (read, what) = match relation {
        Some(relation) => (
            src.catalog().finer_than_microsecond_columns(relation),
            relation,
        ),
        None => (
            seeded!(
                "load-key-query-finer-unread",
                Ok(Vec::new()),
                src.catalog().finer_than_microsecond_in_query(query)
            ),
            "the export query",
        ),
    };
    read.unwrap_or_else(|e| {
        log::warn!(
            target: "rivet::preflight::type_report",
            "export '{export}': could not read the sub-microsecond columns of `{what}`: {e:#}"
        );
        Vec::new()
    })
}

/// One unit's resolved mappings, with overrides that narrow the source type downgraded to lossy.
pub fn probe_mappings(
    src: &mut dyn source::Source,
    stream: bool,
    query: &str,
    column_overrides: &ColumnOverrides,
) -> Result<Vec<crate::types::TypeMapping>> {
    let mut mappings = if stream {
        let detected = src
            .catalog()
            .type_mappings(query, &ColumnOverrides::new())?;
        source::cdc::refuse_by_override_table(src, query, &detected, column_overrides)?;
        detected
            .into_iter()
            .map(|m| source::cdc::retype_for_stream(m, column_overrides))
            .collect::<Result<Vec<_>>>()?
    } else {
        src.catalog().type_mappings(query, column_overrides)?
    };

    let src = std::cell::RefCell::new(src);
    downgrade_narrowing_overrides(
        &mut mappings,
        column_overrides,
        || {
            src.borrow_mut()
                .catalog()
                .type_mappings(query, &ColumnOverrides::new())
        },
        || {
            src.borrow_mut()
                .catalog()
                .finer_than_microsecond_in_query(query)
        },
    )?;
    if !stream && seeded!("check-run-refusal-split", false, true) {
        mappings = mappings.into_iter().map(refuse_unmapped).collect();
    }
    Ok(mappings)
}

/// A batch column no Arrow type carries is refused, under every policy, with the reason its mapping names.
fn refuse_unmapped(m: crate::types::TypeMapping) -> crate::types::TypeMapping {
    if m.arrow_type.is_some() || m.refusal.is_some() {
        return m;
    }
    #[expect(clippy::wildcard_enum_match_arm)]
    let reason = match &m.rivet_type {
        crate::types::RivetType::Unsupported { reason, .. } => reason.clone(),
        _ => "no Rivet mapping for this source type".to_string(),
    };
    m.with_refusal(reason)
}

#[cfg(test)]
mod tests {
    /// A batch column with no Arrow type is refused under every policy, with its reason; the rest is untouched.
    #[test]
    fn an_unmapped_batch_column_is_refused_under_every_policy_and_nothing_else_is() {
        use crate::types::policy::TypePolicy;
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let col = |name: &str, t: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple(name, "native", true), t)
        };
        let unmapped = col(
            "net",
            RivetType::Unsupported {
                native_type: "cidr".into(),
                reason: "no arrow type".into(),
            },
        );
        let refused = super::refuse_unmapped(unmapped);
        assert_eq!(refused.refusal.as_deref(), Some("no arrow type"));
        for policy in [TypePolicy::warn_only(), TypePolicy::strict()] {
            let v = policy.validate(std::slice::from_ref(&refused));
            assert!(v.len() == 1 && v[0].fatal && v[0].refused, "{v:?}");
        }
        let mapped = col("id", RivetType::Int64);
        assert_eq!(super::refuse_unmapped(mapped.clone()).refusal, None);
        let own = col(
            "x",
            RivetType::Unsupported {
                native_type: "t".into(),
                reason: "r".into(),
            },
        )
        .with_refusal("own remedy");
        assert_eq!(
            super::refuse_unmapped(own).refusal.as_deref(),
            Some("own remedy")
        );
    }
}

//! One keyset page: what it seeks by, where the next one starts, and the committed pages a resume takes over.

use crate::config::IncrementalCursorMode;
use crate::error::Result;
use crate::pipeline::chunked;
use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, KeysetPlan, ResolvedRunPlan};

/// Rehydrate a keyset resume's prior committed pages WITH a destination probe.
pub(super) fn rehydrate_keyset_pages_probed(
    st: &crate::state::StateStore,
    run_id: &str,
    plan: &ResolvedRunPlan,
    summary: &mut crate::pipeline::RunSummary,
) -> anyhow::Result<()> {
    let probe: Option<chunked::Listed> = match crate::destination::create_destination(
        &plan.destination,
    ) {
        Ok(dest) if dest.capabilities().commit_protocol.leaves_objects_at_rest() => {
            match dest.list_prefix("") {
                Ok(listing) => Some(
                    listing
                        .iter()
                        .map(|m| {
                            let base = m.key.rsplit('/').next().unwrap_or(&m.key);
                            (base.to_string(), m.size_bytes)
                        })
                        .collect::<chunked::Listed>(),
                ),
                Err(e) => {
                    log::warn!(
                        target: "rivet_pipeline::pipeline::keyset", "keyset resume: cannot list the destination to verify prior \
                         pages ({e:#}) — declaring from the state DB unverified"
                    );
                    None
                }
            }
        }
        _ => None,
    };
    let (_, missing) =
        chunked::rehydrate_manifest_parts_probed(st, run_id, summary, probe.as_ref())?;
    if !missing.is_empty() {
        let names: Vec<&str> = missing.iter().map(|(_, n)| n.as_str()).collect();
        return Err(committed_pages_gone(&plan.export_name, &names));
    }
    crate::pipeline::finalize::record_where_it_goes_on(st, plan, run_id)
}

/// The cursor plan a keyset page seeks by: the key column alone.
pub(crate) fn key_plan_of(kp: &KeysetPlan) -> IncrementalCursorPlan {
    IncrementalCursorPlan {
        primary_column: kp.key_column.clone(),
        fallback_column: None,
        mode: IncrementalCursorMode::SingleColumn,
        settle: None,
    }
}

/// The `KeysetPlan` of a `ResolvedRunPlan`.
pub(crate) fn keyset_plan(plan: &ResolvedRunPlan) -> Result<&KeysetPlan> {
    if let ExtractionStrategy::Keyset(kp) = &plan.strategy {
        return Ok(kp);
    }
    crate::rivet_bail!(
        crate::error::codes::INTERNAL_RUN_INVARIANT,
        "export '{}': the keyset runner was given a {} plan",
        plan.export_name,
        plan.strategy.mode_label()
    )
}

/// Parallel keyset (feat/parallel-keyset).
pub(super) fn seek_tag(seek: Option<&str>) -> String {
    match seek {
        None => "start".to_string(),
        Some(v) => {
            let mut h: u64 = 0xcbf29ce484222325;
            for b in v.as_bytes() {
                h ^= u64::from(*b);
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
            format!("{h:016x}")
        }
    }
}

/// The seek bound after a page: `None` on a short (last) page, else its max key.
fn committed_pages_gone(export: &str, names: &[&str]) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::DEST_COMMITTED_PART_GONE,
        format!(
            "keyset resume: {} committed page part(s) are GONE from the destination \
             ({}): a cleanup of the bucket deleted them, or a `rivet load` with \
             `cleanup_source: true` that this state does not record because it was put back \
             from an older copy. Refusing to \
             finalize a Success manifest naming deleted files (their rows would be \
             silently absent). Reset this export's keyset state (`rivet state \
             reset -c <config> --export {export}`) so the whole range is re-read, \
             or point the export at a fresh prefix.",
            names.len(),
            names.join(", "),
        ),
    )
}

pub(crate) fn next_seek(
    prev: Option<&str>,
    rows: usize,
    page_size: usize,
    next: Option<String>,
    key: &str,
    page: usize,
    who: &str,
) -> Result<Option<String>> {
    if rows < page_size {
        return Ok(None);
    }
    let Some(next) = next else {
        let text = format!(
            "{who}: keyset could not read the '{key}' value from the last row of page {page} \
             (NULL or unsupported type) — cannot advance safely (last readable key: {}). \
             The key must be NOT NULL and one of: integer, float, string, timestamp, date, uuid.",
            prev.unwrap_or("<none>"),
        );
        let code = crate::error::codes::SOURCE_PROBE_UNREADABLE;
        return Err(anyhow::Error::new(
            crate::error::CodedError::new(code, text)
                .in_group(Some(crate::error::FailureGroup::KeysetUnreadableKey)),
        ));
    };
    if prev == Some(next.as_str()) {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_KEYSET_KEY_COARSE,
            "keyset page {page} ended on the same '{key}' value it started after ({next}): the key's \
             rendering is coarser than its values (e.g. a TIMESTAMP(7..9) read at microseconds), so the \
             seek cannot advance. Page on a unique key rivet reads exactly."
        );
    }
    Ok(Some(next))
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::pipeline::keyset::pages::{
        committed_pages_gone, key_plan_of, keyset_plan, next_seek, rehydrate_keyset_pages_probed,
        seek_tag,
    };
    use crate::plan::{ExtractionStrategy, KeysetPlan};

    /// A keyset page the destination holds at another size than the state logged is refused on resume, never declared.
    #[test]
    fn a_keyset_page_of_another_size_is_refused_on_resume() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = tempfile::tempdir().unwrap();
        let st =
            crate::state::StateStore::open_at_path(&state_dir.path().join("state.db")).unwrap();
        let (run_id, name) = ("r_pages", "orders_page_00001.parquet");
        st.parts()
            .record_file(crate::state::FilePart {
                run_id,
                export_name: "orders",
                file_name: name,
                rows: 3,
                bytes: 5,
                format: "parquet",
                compression: None,
                cursor_high: Some("3"),
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        let plan = crate::pipeline::chunked::m8_plan(dir.path());
        let summary = || {
            crate::pipeline::summary::RunSummary::stub_for_testing(run_id, String::from("orders"))
        };
        std::fs::write(dir.path().join(name), b"12345").unwrap();
        let mut whole = summary();
        rehydrate_keyset_pages_probed(&st, run_id, &plan, &mut whole).unwrap();
        assert_eq!(
            whole.manifest_parts.len(),
            1,
            "the page at its logged size is declared"
        );
        std::fs::write(dir.path().join(name), b"1234567").unwrap();
        let err = rehydrate_keyset_pages_probed(&st, run_id, &plan, &mut summary()).unwrap_err();
        assert!(format!("{err:#}").contains(name), "{err:#}");
    }

    /// The keyset accessors read the plan's keyset strategy: its key column and page size.
    #[test]
    fn the_keyset_accessors_read_the_plans_keyset_strategy() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = crate::pipeline::chunked::m8_plan(dir.path());
        plan.strategy = ExtractionStrategy::Keyset(KeysetPlan {
            key_column: "id".into(),
            chunk_size: 3,
            checkpoint: false,
            incremental: false,
            parallel: 1,
            key_rest: Vec::new(),
        });
        assert_eq!(keyset_plan(&plan).unwrap().chunk_size, 3);
        assert_eq!(
            key_plan_of(keyset_plan(&plan).unwrap()).primary_column,
            "id"
        );
    }

    /// `next_seek` over a full page with the given bounds.
    fn seek(prev: Option<&str>, next: Option<&str>) -> Result<Option<String>> {
        next_seek(prev, 3, 3, next.map(str::to_string), "ID", 1, "export 'x'")
    }

    #[test]
    fn a_page_that_ends_on_its_start_bound_is_refused() {
        let ts = "2024-01-01T00:00:00.123456";
        assert!(next_seek(Some(ts), 3, 3, Some(ts.into()), "T9", 3, "export 'x'").is_err());
        assert_eq!(seek(Some("7"), Some("14")).unwrap().as_deref(), Some("14"));
        assert_eq!(seek(None, Some("7")).unwrap().as_deref(), Some("7"));
    }

    #[test]
    fn a_short_page_is_the_last_even_without_a_key() {
        assert_eq!(
            next_seek(Some("7"), 2, 3, None, "ID", 1, "export 'x'").unwrap(),
            None
        );
        assert_eq!(
            next_seek(Some("7"), 2, 3, Some("7".into()), "ID", 1, "x").unwrap(),
            None
        );
    }

    #[test]
    fn an_unreadable_key_error_is_classified_and_names_the_last_readable_key() {
        let err = seek(Some("7"), None).unwrap_err();
        let msg = err.to_string();
        assert_eq!(
            crate::error::failure_group(&err),
            Some(crate::error::FailureGroup::KeysetUnreadableKey),
            "{msg}"
        );
        assert!(msg.contains("last readable key: 7"), "{msg}");
        assert!(msg.starts_with("export 'x': "), "{msg}");
    }

    const FNV_ID_000300: &str = "c4c7be0f3cc9638a";

    #[test]
    fn seek_tag_is_deterministic_and_distinguishes_seeks() {
        assert_eq!(seek_tag(None), "start");
        assert_eq!(seek_tag(Some("id-000300")), seek_tag(Some("id-000300")));
        assert_ne!(seek_tag(Some("id-000300")), seek_tag(Some("id-000600")));
        assert_ne!(seek_tag(Some("id-000300")), seek_tag(None));
        assert_eq!(seek_tag(Some("id-000300")), FNV_ID_000300);
        let t = seek_tag(Some("anything"));
        assert_eq!(t.len(), 16);
        assert!(
            t.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
    }

    /// `next_seek` and the resume's gone-parts refusal carry their codes.
    #[test]
    fn a_coarse_key_an_unreadable_key_and_gone_pages_are_refused_by_code() {
        let ts = "2024-01-01 00:00:00.000001";
        let err = next_seek(
            Some(ts),
            10,
            10,
            Some(ts.to_string()),
            "ts",
            3,
            "export 'o'",
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_KEYSET_KEY_COARSE", 5);
        let err = next_seek(None, 10, 10, None, "ts", 3, "export 'o'").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_PROBE_UNREADABLE", 5);
        let err = committed_pages_gone("orders", &["orders_pk_w0_1.parquet"]);
        crate::error::assert_coded(&err, "RIVET_DEST_COMMITTED_PART_GONE", 5);
        assert!(format!("{err}").contains("--export orders`"), "{err}");
    }
}

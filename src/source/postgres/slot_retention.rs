//! The retained-WAL warnings of PostgreSQL replication slots, for the run and for `rivet doctor`.

/// A slot pinning more retained WAL than this fails the check.
pub(crate) const PG_RETAINED_WAL_FAIL_BYTES: i64 = 1 << 30;

/// The bar, with a test seam.
fn retained_wal_bar() -> i64 {
    std::env::var("RIVET_TEST_SLOT_WAL_BAR")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(PG_RETAINED_WAL_FAIL_BYTES)
}

/// `bytes` as MiB with one decimal.
pub(crate) fn mib(bytes: i64) -> String {
    let high = f64::from(i32::try_from(bytes >> 32).unwrap_or_default());
    let low = f64::from(u32::try_from(bytes & 0xFFFF_FFFF).unwrap_or_default());
    format!(
        "{:.1} MiB",
        (high * 4_294_967_296.0 + low) / (1024.0 * 1024.0)
    )
}

/// Verdict for the export's own slot.
pub(crate) fn pg_retained_wal_warning(
    slot: &str,
    retained_bytes: i64,
    active: bool,
) -> Option<String> {
    if retained_bytes < retained_wal_bar() {
        return None;
    }
    Some(format!(
        "slot '{slot}' is pinning {} of WAL (active={active}) — the source disk is filling. \
         This run will drain it, but a drain that far behind takes time and the WAL keeps \
         growing meanwhile. If capture here is retired instead: \
         SELECT pg_drop_replication_slot('{slot}'); consider max_slot_wal_keep_size as a \
         blast-radius bound",
        mib(retained_bytes)
    ))
}

/// The same question for slots the CALLER did not name as its own.
pub(crate) fn pg_foreign_slots_warning(
    foreign: &[(String, i64, String)],
    may_be_owned_elsewhere: bool,
) -> Option<String> {
    let bar = retained_wal_bar();
    let total: i64 = foreign.iter().map(|(_, b, _)| *b).sum();
    if foreign.is_empty() {
        return None;
    }
    if total < bar {
        return None;
    }
    let mut sorted: Vec<&(String, i64, String)> = foreign.iter().collect();
    sorted.sort_by_key(|(_, b, _)| -*b);
    let listing = sorted
        .iter()
        .take(10)
        .map(|(n, b, kind)| {
            if kind == "physical" {
                format!(
                    "{n} ({}, PHYSICAL — a standby's, not a CDC leftover)",
                    mib(*b)
                )
            } else {
                format!("{n} ({})", mib(*b))
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let more = foreign.len().saturating_sub(10);
    let tail = if more > 0 {
        format!(" and {more} more")
    } else {
        String::new()
    };
    let head = format!(
        "inactive slot(s) are pinning WAL: {listing}{tail} — {} across {} slot(s)",
        mib(total),
        foreign.len()
    );
    Some(if may_be_owned_elsewhere {
        format!(
            "{head}. This run drains ONE export's slot and cannot tell whether another \
             export in your config, or another tool, owns the rest — `rivet doctor -c \
             <your config>` sees them all and will say which are genuinely unclaimed. \
             Do NOT drop a slot on this warning alone"
        )
    } else {
        format!(
            "{head}, and none belongs to this config. If the consumer is gone for good: \
             SELECT pg_drop_replication_slot('{}') — but never for a slot marked \
             PHYSICAL, which is a standby's",
            sorted
                .iter()
                .find(|(_, _, k)| k != "physical")
                .map(|(n, _, _)| n.as_str())
                .unwrap_or("<slot>")
        )
    })
}

/// The retained-WAL warnings for `slot` and for inactive slots nobody here owns, on `client`.
pub(crate) fn pg_retention_warnings_on(client: &mut postgres::Client, slot: &str) -> Vec<String> {
    let slot = slot.to_string();
    let mut out = Vec::new();
    let own = client
        .query_opt(
            "SELECT active, COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::pg_catalog.int8 \
             FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .ok()
        .flatten()
        .and_then(|row| {
            pg_retained_wal_warning(&slot, row.get(1), row.get(0))
        });
    out.extend(own);
    let ours = vec![slot];
    if let Ok(rows) = client.query(
        "SELECT slot_name, COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::pg_catalog.int8, \
                slot_type \
         FROM pg_replication_slots WHERE NOT active AND slot_name <> ALL($1)",
        &[&ours],
    ) {
        let foreign: Vec<(String, i64, String)> = rows
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect();
        if let Some(w) = pg_foreign_slots_warning(&foreign, true) {
            out.push(w);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::mib;

    /// `mib` prints the text `bytes as f64 / 2^20` printed, across the whole `i64` range.
    #[test]
    fn mib_is_exact_at_and_above_4_gib() {
        for (bytes, text) in [
            (0, "0.0 MiB"),
            (1_048_576, "1.0 MiB"),
            ((1 << 32) - 1, "4096.0 MiB"),
            (1 << 32, "4096.0 MiB"),
            (5 << 30, "5120.0 MiB"),
            (1 << 40, "1048576.0 MiB"),
            (i64::MAX, "8796093022208.0 MiB"),
            (-(5 << 30), "-5120.0 MiB"),
            (i64::MIN, "-8796093022208.0 MiB"),
        ] {
            assert_eq!(mib(bytes), text, "{bytes}");
        }
    }
}

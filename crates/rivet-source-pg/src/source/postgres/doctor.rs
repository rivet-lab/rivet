//! The PostgreSQL answers to `rivet doctor`: source auth and the replication-slot health of a change stream.

use crate::config::dial::postgres::Pg as _;
use crate::source::postgres;
use crate::source::postgres::cdc;
use crate::source::preflight::PositionOf;

use crate::config::{Config, DEFAULT_PG_SLOT, ExportConfig, MongoConfig, TlsConfig};
use crate::error::Result;
use crate::source::postgres::slot_retention::{
    PG_RETAINED_WAL_FAIL_BYTES, pg_foreign_slots_warning, pg_retained_wal_warning,
};
use crate::source::preflight::{DoctorCheck, EngineDoctor, HarmNote, mib};

impl EngineDoctor for postgres::PostgresEngine {
    fn check_source_auth(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        _mongo: Option<&MongoConfig>,
    ) -> Result<()> {
        let mut client = postgres::connect_client(url, tls)?;
        client.simple_query("SELECT 1").pg()?;
        Ok(())
    }

    fn harm_permission_note(&self) -> Option<HarmNote> {
        None
    }

    fn cdc_health_checks(
        &self,
        config: &Config,
        url: &str,
        exports: &[&ExportConfig],
        position_of: PositionOf<'_>,
        checks: &mut Vec<DoctorCheck>,
    ) -> Result<()> {
        pg_checks(
            url,
            config.source.tls.as_ref(),
            exports,
            position_of,
            checks,
        )
    }
}

struct PgSlot {
    active: bool,
    retained_bytes: i64,
}

/// `resume_ckpt`: a position of the stream is kept.
fn pg_slot_verdict(
    export: &str,
    slot: &str,
    state: Option<PgSlot>,
    resume_ckpt: bool,
) -> DoctorCheck {
    let name = format!("CDC slot '{slot}' (export '{export}')");
    match state {
        None if resume_ckpt => DoctorCheck::new(
            name,
            false,
            Some(cdc::slot::pg_slot_missing_refusal(
                slot,
                crate::source::cdc::PriorRun {
                    checkpoint: true,
                    snapshot: false,
                },
            )),
            None,
        ),
        None => DoctorCheck::new(
            name,
            true,
            Some("slot absent — created on the first run".into()),
            None,
        ),
        Some(s) if s.retained_bytes < PG_RETAINED_WAL_FAIL_BYTES => DoctorCheck::new(
            name,
            true,
            Some(format!(
                "retained WAL {}, active={}",
                mib(s.retained_bytes),
                s.active
            )),
            None,
        ),
        Some(s) => DoctorCheck::new(
            name,
            false,
            pg_retained_wal_warning(slot, s.retained_bytes, s.active),
            Some(format!(
                "run the CDC export to drain it (advancing the slot releases WAL), or drop it \
                 if capture is retired: SELECT pg_drop_replication_slot('{slot}'); consider \
                 max_slot_wal_keep_size as a blast-radius bound"
            )),
        ),
    }
}

/// Verdict over *other* inactive slots on the instance.
fn pg_foreign_slots_verdict(foreign: &[(String, i64, String)]) -> DoctorCheck {
    let name = "CDC other inactive slots".to_string();
    if foreign.is_empty() {
        return DoctorCheck::new(name, true, Some("none".into()), None);
    }
    match pg_foreign_slots_warning(foreign, false) {
        None => {
            let total: i64 = foreign.iter().map(|(_, b, _)| *b).sum();
            let listing = foreign
                .iter()
                .map(|(n, b, _)| format!("{n} ({})", mib(*b)))
                .collect::<Vec<_>>()
                .join(", ");
            DoctorCheck::new(
                name,
                true,
                Some(format!(
                    "inactive but small: {listing} — {} across {} slot(s)",
                    mib(total),
                    foreign.len()
                )),
                None,
            )
        }
        Some(why) => DoctorCheck::new(name, false, Some(why), None),
    }
}

fn pg_checks(
    url: &str,
    tls: Option<&TlsConfig>,
    exports: &[&ExportConfig],
    position_of: PositionOf<'_>,
    checks: &mut Vec<DoctorCheck>,
) -> Result<()> {
    let mut client = postgres::connect_client(url, tls)?;
    let mut ours: Vec<String> = Vec::new();
    for e in exports {
        let slot = e
            .cdc
            .as_ref()
            .and_then(|c| c.slot.clone())
            .unwrap_or_else(|| DEFAULT_PG_SLOT.to_string());
        let row = client.query_opt(
            "SELECT active, COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::pg_catalog.int8 \
             FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        ).pg()?;
        let state = row.map(|r| PgSlot {
            active: r.get(0),
            retained_bytes: r.get(1),
        });
        let resume_ckpt = position_of(e).load()?.is_some();
        checks.push(pg_slot_verdict(&e.name, &slot, state, resume_ckpt));
        ours.push(slot);
    }
    let rows = client.query(
        "SELECT slot_name, COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::pg_catalog.int8, \
                slot_type \
         FROM pg_replication_slots WHERE NOT active AND slot_name <> ALL($1)",
        &[&ours],
    ).pg()?;
    let foreign: Vec<(String, i64, String)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    checks.push(pg_foreign_slots_verdict(&foreign));
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::config::{Config, ExportConfig};
    use crate::source::cdc::{CheckpointFile, PositionStore};
    use crate::source::postgres::doctor::{
        PgSlot, pg_checks, pg_foreign_slots_verdict, pg_slot_verdict,
    };
    use crate::source::postgres::slot_retention::{
        PG_RETAINED_WAL_FAIL_BYTES, pg_foreign_slots_warning,
    };

    #[test]
    fn pg_absent_slot_with_no_checkpoint_is_healthy_created_on_first_run() {
        let c = pg_slot_verdict("orders", "rivet_orders", None, false);
        assert!(c.ok);
        assert!(c.detail.unwrap().contains("first run"));
    }

    /// The case the old signature could not express, and the reason it was added.
    #[test]
    fn pg_absent_slot_with_a_resume_checkpoint_fails_and_names_the_recovery_order() {
        let c = pg_slot_verdict("orders", "rivet_orders", None, true);
        assert!(
            !c.ok,
            "a dropped slot under an existing checkpoint is not a first run: {c:?}"
        );
        assert_eq!(
            c.detail,
            Some(format!(
                "pg cdc: slot 'rivet_orders' is missing but a position from a prior run is on \
                 record — the slot was dropped or invalidated, and the changes since \
                 then are no longer in the log. To accept the loss of those changes and \
                 capture from now on, run `rivet state reset` for the export (for `rivet cdc`, \
                 delete its checkpoint file); or: {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            )),
            "doctor checks the checkpoint only, so it must name the checkpoint and nothing else"
        );
    }

    #[test]
    fn pg_small_retained_wal_is_healthy_large_fails_with_drop_hint() {
        let ok = pg_slot_verdict(
            "orders",
            "s",
            Some(PgSlot {
                active: false,
                retained_bytes: 10 << 20,
            }),
            false,
        );
        assert!(ok.ok, "10 MiB retained is healthy");

        let at = pg_slot_verdict(
            "orders",
            "s",
            Some(PgSlot {
                active: false,
                retained_bytes: PG_RETAINED_WAL_FAIL_BYTES,
            }),
            false,
        );
        assert!(!at.ok, "exactly the bar fails, as the run warning does");

        let bad = pg_slot_verdict(
            "orders",
            "s",
            Some(PgSlot {
                active: false,
                retained_bytes: 2 << 30,
            }),
            false,
        );
        assert!(!bad.ok, "2 GiB retained fails");
        assert!(bad.hint.unwrap().contains("pg_drop_replication_slot('s')"));
    }

    #[test]
    fn pg_foreign_inactive_slots_fail_only_when_pinning_wal() {
        assert!(pg_foreign_slots_verdict(&[]).ok);
        let small =
            pg_foreign_slots_verdict(&[("ingestr_leftover".into(), 1 << 20, "logical".into())]);
        assert!(small.ok, "a small inactive slot is a note, not a failure");
        let d = small.detail.unwrap();
        assert!(
            d.contains("ingestr_leftover") && d.contains("1 slot(s)"),
            "the healthy note carries BOTH — the name, because a lingering slot is \
             worth knowing about while it is still small, and the total, because \
             reporting only the max is what let 1.96 GiB across eight read as OK: {d}"
        );
        let big =
            pg_foreign_slots_verdict(&[("ingestr_leftover".into(), 5 << 30, "logical".into())]);
        assert!(!big.ok, "an abandoned slot pinning GiBs fails");
        assert!(big.detail.unwrap().contains("ingestr_leftover"));
    }

    /// The hazard is a FILLING DISK, and a disk is filled by the total.
    #[test]
    fn a_fleet_of_sub_threshold_slots_still_fills_the_disk() {
        let third = PG_RETAINED_WAL_FAIL_BYTES / 3;
        let fleet: Vec<(String, i64, String)> = (0..8)
            .map(|i| (format!("orphan_{i}"), third, "logical".to_string()))
            .collect();
        assert!(
            fleet
                .iter()
                .all(|(_, b, _)| *b < PG_RETAINED_WAL_FAIL_BYTES),
            "the fixture must be under the bar per-slot or it proves nothing about the sum"
        );
        let w = pg_foreign_slots_warning(&fleet, false)
            .expect("8 slots at a third of the bar is 2.6x the bar in total");
        assert!(
            w.contains("8 slot(s)"),
            "say how many, or an operator cannot tell an aggregate finding from a \
             single fat slot: {w}"
        );
    }

    /// A PHYSICAL slot belongs to a standby.
    #[test]
    fn a_physical_slot_is_reported_but_never_the_one_the_drop_hint_names() {
        let w = pg_foreign_slots_warning(
            &[
                (
                    "standby_1".into(),
                    PG_RETAINED_WAL_FAIL_BYTES * 4,
                    "physical".into(),
                ),
                (
                    "dead_logical".into(),
                    PG_RETAINED_WAL_FAIL_BYTES,
                    "logical".into(),
                ),
            ],
            false,
        )
        .expect("both are past the bar");
        assert!(
            w.contains("standby_1") && w.contains("PHYSICAL"),
            "report it — it really is pinning WAL: {w}"
        );
        assert!(
            w.contains("pg_drop_replication_slot('dead_logical')"),
            "but the ready-to-paste command must name the LOGICAL one, even though the \
             physical slot is the biggest: {w}"
        );
    }

    /// A `run` sees ONE export, so a sibling export's slot is indistinguishable from an abandoned one.
    #[test]
    fn the_run_path_reports_the_wal_but_never_the_verdict() {
        let one = [(
            "someone_elses".to_string(),
            PG_RETAINED_WAL_FAIL_BYTES,
            "logical".to_string(),
        )];
        let from_run = pg_foreign_slots_warning(&one, true).expect("past the bar");
        assert!(
            !from_run.contains("pg_drop_replication_slot"),
            "a run must not hand over a command that can destroy a sibling export's \
             resume anchor: {from_run}"
        );
        assert!(
            from_run.contains("rivet doctor"),
            "...it must point at the tool that CAN answer the ownership question: \
             {from_run}"
        );
        let from_doctor = pg_foreign_slots_warning(&one, false).expect("past the bar");
        assert!(
            from_doctor.contains("pg_drop_replication_slot"),
            "doctor was handed the whole config and excluded every slot in it, so it \
             may say so: {from_doctor}"
        );
    }

    /// An unreachable server is a failed probe, never a silent pass of the slot checks.
    #[test]
    fn pg_checks_refuses_an_unreachable_server_and_adds_no_check() {
        let cfg = Config::from_yaml(
            "source:\n  type: postgres\n  url: postgresql://u:p@127.0.0.1:1/db\nexports:\n\
             \x20 - name: t\n    table: t\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: { checkpoint: ./t.ckpt }\n    destination: { type: local, path: ./out }\n",
        )
        .expect("a config");
        let exports: Vec<&ExportConfig> = cfg.exports.iter().collect();
        let mut checks = Vec::new();
        let out = pg_checks(
            "postgresql://u:p@127.0.0.1:1/db",
            None,
            &exports,
            &|_: &ExportConfig| -> Box<dyn PositionStore> {
                Box::new(CheckpointFile("./t.ckpt".into()))
            },
            &mut checks,
        );
        let why = format!("{:#}", out.expect_err("a dead port must be an error"));
        assert!(why.contains("error connecting to server"), "{why}");
        assert!(checks.is_empty(), "{checks:?}");
    }
}

#[cfg(test)]
mod slot_retention_warning_tests {
    use crate::source::postgres::slot_retention::{
        PG_RETAINED_WAL_FAIL_BYTES, pg_foreign_slots_warning, pg_retained_wal_warning,
    };

    /// The threshold has ONE definition, and both callers must sit on the same side of it.
    #[test]
    fn an_ordinary_backlog_is_silent_and_a_pinned_slot_names_its_escape() {
        assert_eq!(pg_retained_wal_warning("s", 0, true), None);
        assert_eq!(
            pg_retained_wal_warning("s", PG_RETAINED_WAL_FAIL_BYTES - 1, false),
            None,
            "one byte under the bar must stay silent — the boundary is the whole \
             contract, and an off-by-one here makes the warning fire on every run"
        );

        let w = pg_retained_wal_warning("mine", PG_RETAINED_WAL_FAIL_BYTES, true)
            .expect("at the bar the operator must be told");
        assert!(w.contains("mine"), "name the slot: {w}");
        assert!(
            w.contains("pg_drop_replication_slot") && w.contains("max_slot_wal_keep_size"),
            "name what to DO — a warning without an escape is noise: {w}"
        );
        assert!(
            w.contains("This run will drain it"),
            "and be honest that the run itself fixes this case, or an operator drops a \
             slot that was about to be drained: {w}"
        );
    }

    /// The foreign slots are the dangerous half: nobody is draining them, so their WAL is pinned until a human acts.
    #[test]
    fn foreign_slots_warn_past_the_bar_and_report_the_aggregate() {
        assert_eq!(pg_foreign_slots_warning(&[], false), None);
        assert_eq!(
            pg_foreign_slots_warning(&[("small".into(), 1024, "logical".into())], false),
            None,
            "an inactive slot holding a KiB is not a hazard; warning about it teaches \
             operators to ignore the message"
        );

        assert!(
            pg_foreign_slots_warning(
                &[(
                    "at_the_bar".into(),
                    PG_RETAINED_WAL_FAIL_BYTES,
                    "logical".into()
                )],
                false
            )
            .is_some(),
            "a slot sitting exactly ON the bar must be reported — `<=` here would let \
             the single most common boundary value through in silence"
        );
        assert_eq!(
            pg_foreign_slots_warning(
                &[(
                    "under".into(),
                    PG_RETAINED_WAL_FAIL_BYTES - 1,
                    "logical".into()
                )],
                false
            ),
            None,
            "...and one byte under it must not be"
        );

        let phys = pg_foreign_slots_warning(
            &[(
                "standby".into(),
                PG_RETAINED_WAL_FAIL_BYTES + 1,
                "physical".into(),
            )],
            false,
        )
        .expect("past the bar");
        assert!(
            phys.contains("PHYSICAL — a standby's"),
            "a physical slot must be labelled — the drop hint must never name a \
             standby's slot as a CDC leftover: {phys}"
        );
        let logi = pg_foreign_slots_warning(
            &[(
                "leftover".into(),
                PG_RETAINED_WAL_FAIL_BYTES + 1,
                "logical".into(),
            )],
            false,
        )
        .expect("past the bar");
        assert!(
            !logi.contains("PHYSICAL — a standby's"),
            "...and a logical one must NOT be. Asserted on the per-slot LABEL, not on \
             the word: the message's closing caveat says `never for a slot marked \
             PHYSICAL` regardless, so a bare substring check passes on every input \
             and grades nothing: {logi}"
        );

        let many = |n: usize| -> String {
            let slots: Vec<(String, i64, String)> = (0..n)
                .map(|i| {
                    (
                        format!("s{i}"),
                        PG_RETAINED_WAL_FAIL_BYTES + 1 + i64::try_from(i).unwrap(),
                        "logical".to_string(),
                    )
                })
                .collect();
            pg_foreign_slots_warning(&slots, false).expect("past the bar")
        };
        assert!(
            !many(10).contains("more"),
            "exactly ten slots all fit in the listing — a tail here would claim \
             something was hidden when nothing was: {}",
            many(10)
        );
        assert!(
            many(11).contains("and 1 more"),
            "and the eleventh must be counted, or the operator reads a truncated \
             listing as the whole set: {}",
            many(11)
        );

        let big = PG_RETAINED_WAL_FAIL_BYTES + 1;
        let w = pg_foreign_slots_warning(
            &[
                ("small".into(), 4096, "logical".into()),
                ("orphan_a".into(), big, "logical".into()),
                ("orphan_b".into(), big * 2, "logical".into()),
            ],
            false,
        )
        .expect("two slots past the bar must be reported");
        assert!(
            w.contains("orphan_a") && w.contains("orphan_b"),
            "list every offender, not just the worst — an operator fixing one and \
             re-running should not have to discover the rest one at a time: {w}"
        );
        assert!(
            w.contains("small"),
            "every contributor is listed — the total is what matters: {w}"
        );
        assert!(
            w.contains("pg_drop_replication_slot('orphan_b')"),
            "the ready-to-paste command should name the WORST one: {w}"
        );
        assert!(
            w.contains("none belongs to this config"),
            "doctor's form may state ownership, which is what makes its drop hint \
             safe to offer: {w}"
        );
    }
}

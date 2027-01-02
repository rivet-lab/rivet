//! **Layer: Coordinator** (config → destination → verification → render)

use crate::error::codes;
use anyhow::OrCode as _;
use std::path::Path;

use chrono::NaiveDate;

use crate::config::{Config, ExportConfig};
use crate::destination::placeholder::PlaceholderContext;
use crate::error::Result;
use crate::pipeline::due_delivery::{DueLedger, Told, WayOut};
use crate::pipeline::prefix_verdict::PrefixVerdict;
use crate::pipeline::run_set::RunSet;
use crate::pipeline::validate_manifest::ManifestVerification;
use crate::pipeline::validate_manifest::{Failure, ValidateDepth, verify_with_due};
use crate::state::PromisedRun;

/// Output format mirroring the `rivet reconcile` / `rivet repair` pattern.
pub enum ValidateOutputFormat {
    /// Human-readable summary printed to stdout.
    Pretty,
    /// JSON to the given path or stdout if `None`.
    Json(Option<String>),
}

/// Re-targeting overrides for `rivet validate`.
#[derive(Debug, Default, Clone)]
pub struct ValidateTarget {
    /// `--date YYYY-MM-DD` — override the date used for `{date}`.
    pub date: Option<NaiveDate>,
    /// `--run-id RID` — substitute `{run_id}` in the destination template.
    pub run_id: Option<String>,
    /// `--prefix STRING` — bypass placeholder resolution entirely and verify exactly this prefix.
    pub prefix_override: Option<String>,
    /// `--depth light|sample|full` — the graded verify layer (see [`ValidateDepth`]).
    pub depth: ValidateDepth,
}

impl ValidateTarget {
    /// The same asked of the folder `{date}` named on `day`.
    fn on(&self, day: NaiveDate) -> Self {
        Self {
            date: Some(day),
            ..self.clone()
        }
    }

    fn placeholder_context(&self, export_name: &str) -> PlaceholderContext {
        let mut ctx = match self.date {
            Some(d) => PlaceholderContext::for_date(d, export_name),
            None => PlaceholderContext::for_today(export_name),
        };
        if let Some(rid) = &self.run_id {
            ctx = ctx.with_run_id(rid.clone());
        }
        ctx
    }
}

/// The exports as declared, or as `run` expands them when their prefixes come from the config.
fn exports_to_validate(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    config_dir: &Path,
    run_set: &RunSet,
    target: &ValidateTarget,
) -> Result<Vec<ExportConfig>> {
    if target.prefix_override.is_some()
        || seeded!("validate-reads-literal-partition-prefix", true, false)
    {
        return Ok(run_set.declared().to_vec());
    }
    run_set
        .in_process(engines, &config.source, config_dir, None)
        .map_err(|e| {
            crate::error::recoded(
                &e,
                crate::error::codes::SOURCE_PROBE_UNREADABLE,
                format!(
                    "validate could not list the partitions of a `partition_by` export: the \
                         source holds the partition list and was not readable.\n  {e:#}\n  \
                         Validate one partition without the source with \
                         `rivet validate -c <config> --export <name> --prefix <partition directory>`."
                ),
            )
        })
}

/// One export as `validate` was asked to grade it.
struct Asked<'a> {
    export: &'a ExportConfig,
    target: &'a ValidateTarget,
    warehouses: crate::load::target::Warehouses,
    ledger: &'a DueLedger,
    /// How this export delivers lost rows again, `None` under a pinned `--prefix`.
    way_out: Option<WayOut>,
}

impl<'a> Asked<'a> {
    /// `export` of the config at `config_path`, graded at `target` against `ledger`.
    fn new(
        config: &Config,
        config_path: &str,
        export: &'a ExportConfig,
        (target, warehouses): (&'a ValidateTarget, crate::load::target::Warehouses),
        ledger: &'a DueLedger,
    ) -> Self {
        Self {
            export,
            target,
            warehouses,
            ledger,
            way_out: target
                .prefix_override
                .is_none()
                .then(|| WayOut::of(config, config_path, export)),
        }
    }

    /// The days before whose own folder, under a `{date}`, holds a run that is still due; none where a day was asked for.
    fn other_days(&self) -> std::collections::BTreeSet<NaiveDate> {
        if self.target.date.is_some() {
            return std::collections::BTreeSet::new();
        }
        let export = self.export;
        let baseline = export.cdc.as_ref().is_some_and(|c| c.has_baseline());
        let single = export.table.as_slice();
        let tables = export.multiplex_tables().unwrap_or(single);
        let legs = tables.iter().filter(|_| baseline);
        let legs = legs.map(|table| crate::manifest::snapshot_leg_name(&export.name, table));
        let names: Vec<String> = std::iter::once(export.name.clone()).chain(legs).collect();
        let asked = expanded_destination(export, self.target);
        let on = |day| expanded_destination(export, &self.target.on(day));
        self.ledger
            .other_days(&names, &asked, on)
            .unwrap_or_default()
    }

    /// The due runs `read` finds; a state that does not say them is a finding where the last run is not the whole export.
    fn due(
        &self,
        read: impl FnOnce(&DueLedger) -> Told<Vec<PromisedRun>>,
        hard_failures: &mut Vec<String>,
    ) -> Vec<PromisedRun> {
        read(self.ledger).unwrap_or_else(|e| {
            let told = format!(
                "export '{}': only the last run was verified: the state that records the earlier \
                 ones could not be read: {e}",
                self.export.name
            );
            let whole = self.way_out.as_ref().is_some_and(WayOut::is_any_run);
            if !whole && !hard_failures.contains(&told) {
                hard_failures.push(told);
            }
            Vec::new()
        })
    }
}

/// The ledger the exports are graded against: none for a pinned prefix and for a depth that reads no part.
fn ledger_of(config_path: &str, config: &Config, target: &ValidateTarget) -> DueLedger {
    if seeded!("validate-answers-for-the-last-run-alone", true, false)
        || target.prefix_override.is_some()
        || !target.depth.runs_part_reconcile()
    {
        return DueLedger::empty();
    }
    DueLedger::open(config_path, &config.source)
}

/// Verify every prefix one export delivers to.
fn verify_export(
    asked: &Asked<'_>,
    all_results: &mut Vec<ExportVerdict>,
    hard_failures: &mut Vec<String>,
) {
    let export = asked.export;
    let expanded_dest = expanded_destination(export, asked.target);
    let multiplex = export.multiplex_tables();
    let has_snapshot = export.mode == crate::config::ExportMode::Cdc
        && export.cdc.as_ref().is_some_and(|c| c.has_baseline());
    match multiplex {
        Some(tables) => {
            for table in tables {
                let due = asked.due(
                    |l| l.changes(&export.name, &expanded_dest, table),
                    hard_failures,
                );
                verify_cdc_table(
                    crate::pipeline::cdc_job::dest_for_table(&expanded_dest, table),
                    format!("{}/{}", export.name, table),
                    table,
                    asked,
                    &due,
                    has_snapshot,
                    all_results,
                    hard_failures,
                );
            }
        }
        None if export.mode == crate::config::ExportMode::Cdc => {
            let table = export.table.as_deref().unwrap_or_default();
            let due = asked.due(
                |l| l.changes(&export.name, &expanded_dest, table),
                hard_failures,
            );
            verify_cdc_table(
                expanded_dest,
                export.name.clone(),
                table,
                asked,
                &due,
                has_snapshot,
                all_results,
                hard_failures,
            );
        }
        None => {
            let due = asked.due(|l| l.at(&export.name, &expanded_dest), hard_failures);
            verify_one_prefix(
                expanded_dest,
                export.name.clone(),
                Some(export.name.clone()),
                asked,
                &due,
                false,
                false,
                all_results,
                hard_failures,
            );
        }
    }
}

/// The command's own result: a failed verification outranks one that could not be made.
fn validation_outcome(all_results: &[ExportVerdict], hard_failures: usize) -> Result<()> {
    let verified_wrong = all_results
        .iter()
        .filter(|r| {
            verdict_fails_exit(&r.verification) && r.verification.has_verified_wrong_failure()
        })
        .count();
    let could_not_verify_verdicts = all_results
        .iter()
        .filter(|r| {
            verdict_fails_exit(&r.verification) && !r.verification.has_verified_wrong_failure()
        })
        .count();
    if verified_wrong > 0 {
        return Err(crate::error::coded(
            crate::error::codes::VALIDATE_FAILED,
            format!(
                "rivet validate: {} export(s) failed verification",
                hard_failures + verified_wrong + could_not_verify_verdicts
            ),
        ));
    }
    let could_not_verify = hard_failures + could_not_verify_verdicts;
    if could_not_verify > 0 {
        crate::rivet_bail!(
            crate::error::codes::VALIDATE_UNVERIFIED,
            "rivet validate: {could_not_verify} export(s) could not be verified"
        );
    }
    Ok(())
}

/// Driver for `rivet validate <export>` (or every export when `export_name` is `None`).
pub fn run_validate_command(
    assembly: crate::pipeline::Assembly,
    config_path: &str,
    export_name: Option<&str>,
    format: ValidateOutputFormat,
    target: ValidateTarget,
) -> Result<()> {
    let engines = assembly.engines;
    let config = Config::load_with_params(config_path, None)?;

    let config_dir = Path::new(config_path).parent().unwrap_or(Path::new("."));
    let run_set = RunSet::select(&config, export_name)?;
    refuse_unmeetable_exports(run_set.declared(), target.depth)?;
    let exports = exports_to_validate(engines, &config, config_dir, &run_set, &target)?;

    if run_set.declared().is_empty() {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_NO_EXPORTS,
            "no exports defined in config — nothing to validate"
        );
    }
    if nothing_to_validate(&exports, target.depth) {
        println!("partition_by found no rows in the source: no partition to validate");
        return Ok(());
    }

    if target.prefix_override.is_some() && exports.len() > 1 {
        crate::rivet_bail!(
            crate::error::codes::CLI_OPTION_UNSUPPORTED,
            "--prefix requires --export <name>: cannot apply one override to {} exports",
            exports.len()
        );
    }

    let mut all_results: Vec<ExportVerdict> = Vec::with_capacity(exports.len());
    let mut hard_failures: Vec<String> = Vec::new();

    let mut ledger = ledger_of(config_path, &config, &target);
    for export in &exports {
        let on = |day| expanded_destination(export, &target.on(day));
        if let Err(e) = ledger.follow(&export.name, on) {
            hard_failures.push(format!(
                "export '{}': the folders of its earlier runs could not be read: {e}",
                export.name
            ));
        }
        let asked = Asked::new(
            &config,
            config_path,
            export,
            (&target, assembly.warehouses),
            &ledger,
        );
        verify_export(&asked, &mut all_results, &mut hard_failures);
        for day in asked.other_days() {
            let of_day = target.on(day);
            let asked = Asked::new(
                &config,
                config_path,
                export,
                (&of_day, assembly.warehouses),
                &ledger,
            );
            verify_export(&asked, &mut all_results, &mut hard_failures);
        }
    }

    if target.depth.reads_source() {
        report_unexpanded_partitions(run_set.declared(), &exports, &mut hard_failures);
        grade_against_source(
            engines,
            &config,
            config_dir,
            &exports,
            &target,
            &mut all_results,
            &mut hard_failures,
        );
    }

    settle_recorded_deliveries(config_path, &config.source, &mut all_results)?;

    match format {
        ValidateOutputFormat::Pretty => rivet_core::facade::console::report(|to| {
            render_pretty(to, &all_results, &hard_failures)
        }),
        ValidateOutputFormat::Json(out_path) => {
            render_json(&all_results, &hard_failures, out_path)?
        }
    }

    validation_outcome(&all_results, hard_failures.len())
}

/// Refuses, before any read, a declared export whose `verify: content` the part reconcile of `depth` can never meet.
fn refuse_unmeetable_exports(declared: &[ExportConfig], depth: ValidateDepth) -> Result<()> {
    if !depth.runs_part_reconcile() {
        return Ok(());
    }
    for export in declared {
        crate::pipeline::validate_manifest::refuse_unmeetable_content_verify(
            &export.name,
            export.verify,
            export.destination.destination_type,
            "pass `--depth light` (manifest and _SUCCESS only), or set `verify: size` on the \
             export; `--export` validates the others.",
        )?;
    }
    Ok(())
}

/// Whether an empty partition expansion ends the command before any verdict.
fn nothing_to_validate(exports: &[ExportConfig], depth: ValidateDepth) -> bool {
    exports.is_empty() && !depth.reads_source()
}

/// List each declared `partition_by` export that expanded to no partition: none of its delivery was read back.
fn report_unexpanded_partitions(
    declared: &[ExportConfig],
    exports: &[ExportConfig],
    hard_failures: &mut Vec<String>,
) {
    for d in declared.iter().filter(|d| d.partition_by.is_some()) {
        let expanded = exports.iter().any(|e| {
            e.name == d.name
                || e.partition_window
                    .as_ref()
                    .is_some_and(|w| w.parent == d.name)
        });
        if !expanded {
            hard_failures.push(format!(
                "export '{name}': the delivery was not read back against the source: `partition_by` found no rows in the source, so no partition was validated; check a delivered partition's files with `rivet validate --export {name} --prefix <partition directory>`",
                name = d.name
            ));
        }
    }
}

/// The export's destination with its placeholders and any `--prefix` applied.
fn expanded_destination(
    export: &ExportConfig,
    target: &ValidateTarget,
) -> crate::config::DestinationConfig {
    let ctx = target.placeholder_context(&export.name);
    let mut dest =
        crate::destination::placeholder::expand_destination(export.destination.clone(), &ctx);
    if let Some(p) = &target.prefix_override {
        dest.path = Some(p.clone());
        dest.prefix = Some(p.clone());
    }
    dest
}

/// `--depth source`: read each passed export's delivery back against the source's own counts, or say why it cannot be.
pub fn grade_against_source(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    config_dir: &Path,
    exports: &[ExportConfig],
    target: &ValidateTarget,
    results: &mut [ExportVerdict],
    hard_failures: &mut Vec<String>,
) {
    use crate::pipeline::validate_manifest::Failure;
    use crate::pipeline::validate_source::{grade_export, not_applicable};
    for export in exports {
        if export.destination.destination_type == crate::config::DestinationType::Stdout {
            hard_failures.push(format!(
                "export '{}': the delivery was not read back against the source: a stdout destination keeps nothing to read back; deliver to a local or cloud destination to have it read back",
                export.name
            ));
            continue;
        }
        let asked_prefix = resolved_prefix_for_display(&expanded_destination(export, target));
        let passing = results.iter().position(|r| {
            r.name == export.name
                && r.resolved_prefix == asked_prefix
                && r.verification.manifest_found
                && r.verification.passed
        });
        let unread = not_applicable(export, config.source.source_type).or_else(|| {
            passing
                .is_none()
                .then(|| "no passing delivery to read back".to_string())
        });
        if let Some(reason) = unread {
            let nested = format!("{}/", export.name);
            for r in results
                .iter_mut()
                .filter(|r| r.name == export.name || r.name.starts_with(&nested))
            {
                r.verification.passed = false;
                r.verification
                    .failures
                    .push(Failure::SourceReadbackNotAvailable {
                        reason: reason.clone(),
                    });
            }
            continue;
        }
        let Some(r) = passing.and_then(|at| results.get_mut(at)) else {
            continue;
        };
        let graded = crate::destination::create_destination(&expanded_destination(export, target))
            .and_then(|dest| grade_export(engines, export, &config.source, config_dir, &*dest));
        match graded {
            Ok(found) if found.is_empty() => {}
            Ok(found) => {
                r.verification.passed = false;
                r.verification.failures.extend(found);
            }
            Err(e) => hard_failures.push(format!(
                "export '{}': the source read-back could not complete: {e:#}; \
                 `rivet validate --depth full` grades the delivered files without the source",
                export.name
            )),
        }
    }
}

/// Whether the state may hold what the prefix cannot say: no manifest at all, or a passing manifest without the `_SUCCESS` that ends every run.
fn state_may_settle(v: &ManifestVerification) -> bool {
    v.is_bare_legacy() || (v.passed && !v.success_marker_consistent)
}

/// Turn each bare absent-manifest verdict of a batch export into a lost delivery when the state records a successful run of the export at that destination, and into an unfinished one when the newest run it records there did not end; a passing manifest without `_SUCCESS` is unfinished too when a `--split` unit of the export did not end. A CDC baseline is graded as the leg it runs as, and only for an unfinished run: its consumer may remove a delivered one.
fn settle_recorded_deliveries(
    config_path: &str,
    source: &crate::config::SourceConfig,
    results: &mut [ExportVerdict],
) -> Result<()> {
    if !results
        .iter()
        .any(|r| r.recorded_as.is_some() && state_may_settle(&r.verification))
    {
        return Ok(());
    }
    let Some(state) = crate::state::StateStore::open_if_present(config_path)? else {
        return Ok(());
    };
    let source = source.state_key();
    for r in results.iter_mut() {
        let ExportVerdict {
            resolved_prefix,
            verification,
            recorded_as: Some((export, dest)),
            ..
        } = r
        else {
            continue;
        };
        if !state_may_settle(verification) {
            continue;
        }
        let scope = crate::state::RunScope::new(export, &source);
        let declared = crate::manifest::snapshot_family(export);
        if verification.manifest_found {
            if let Some(run) =
                crate::state::RunsAt::new(&state, scope, &dest.uri()).unfinished_unit()?
            {
                verification.refuse_unfinished(resolved_prefix, declared, &run);
            }
            continue;
        }
        match crate::pipeline::prefix_gate::unmanifested_verdict(dest, &state, scope)? {
            PrefixVerdict::Lost if declared == export => {
                verification.require_recorded_delivery(resolved_prefix, export);
            }
            PrefixVerdict::Partial { run_id: Some(run) } => {
                verification.refuse_unfinished(resolved_prefix, declared, &run);
            }
            PrefixVerdict::Unreadable { cause, .. } => verification.report_unlisted(cause),
            PrefixVerdict::Lost
            | PrefixVerdict::Partial { run_id: None }
            | PrefixVerdict::Absent
            | PrefixVerdict::Untracked
            | PrefixVerdict::Complete
            | PrefixVerdict::CompleteGone { .. }
            | PrefixVerdict::Foreign(_)
            | PrefixVerdict::NotInspectable => {}
        }
    }
    Ok(())
}

/// Exit-code predicate for one export's verdict.
fn verdict_fails_exit(v: &ManifestVerification) -> bool {
    !v.passed && v.has_failures()
}

/// Per-export verdict plus the resolved physical prefix the verifier looked at.
pub struct ExportVerdict {
    pub name: String,
    pub resolved_prefix: String,
    pub verification: ManifestVerification,
    pub recorded_as: Option<(String, crate::config::DestinationConfig)>,
    /// How this export delivers lost rows again.
    pub way_out: Option<WayOut>,
}

impl ExportVerdict {
    /// How the export delivers again the rows its findings say are lost; `None` when none are.
    fn way_out(&self) -> Option<String> {
        let lost = self.verification.failures.iter().any(Failure::loses_rows);
        self.way_out.as_ref().filter(|_| lost).map(WayOut::told)
    }
}

/// Render the destination's resolved prefix for human/JSON output.
fn resolved_prefix_for_display(dest: &crate::config::DestinationConfig) -> String {
    dest.prefix
        .clone()
        .or_else(|| dest.path.clone())
        .unwrap_or_else(|| "<unresolved>".into())
}

/// Verify one CDC table's output at `table_dest`.
#[allow(clippy::too_many_arguments)]
fn verify_cdc_table(
    table_dest: crate::config::DestinationConfig,
    display_name: String,
    table: &str,
    asked: &Asked<'_>,
    due: &[PromisedRun],
    has_snapshot: bool,
    all_results: &mut Vec<ExportVerdict>,
    hard_failures: &mut Vec<String>,
) {
    if has_snapshot {
        let snap = crate::pipeline::cdc_job::dest_for_table(&table_dest, "snapshot");
        let leg = crate::manifest::snapshot_leg_name(&asked.export.name, table);
        let baseline = asked.due(|l| l.at(&leg, &snap), hard_failures);
        verify_one_prefix(
            snap,
            format!("{display_name}/snapshot"),
            Some(leg),
            asked,
            &baseline,
            false,
            false,
            all_results,
            hard_failures,
        );
    }
    verify_one_prefix(
        table_dest,
        display_name,
        None,
        asked,
        due,
        true,
        has_snapshot,
        all_results,
        hard_failures,
    );
}

/// Grade the `__pos` continuity of a change log's parts, on the verdict just recorded.
fn grade_positions(
    dest: &dyn crate::destination::Destination,
    display_name: &str,
    all_results: &mut [ExportVerdict],
    hard_failures: &mut Vec<String>,
) {
    match crate::pipeline::validate_positions::check_positions(dest, "") {
        Ok(pc) if pc.is_ok() => log::info!(
            "export '{}': cdc __pos continuity OK — {} changes across {} parts, range {:?}..{:?}",
            display_name,
            pc.rows,
            pc.parts,
            pc.first,
            pc.last
        ),
        Ok(pc) => {
            if let Some(ev) = all_results.last_mut() {
                ev.verification.passed = false;
                ev.verification
                    .failures
                    .extend(pc.altered.into_iter().map(Into::into));
                for viol in &pc.violations {
                    ev.verification.failures.push(
                        crate::pipeline::validate_manifest::Failure::CdcPositionViolation {
                            detail: format!("export '{}': {}", display_name, viol),
                        },
                    );
                }
            }
        }
        Err(e) => hard_failures.push(format!(
            "export '{}': cdc __pos check could not complete: {:#}",
            display_name, e
        )),
    }
}

/// Grade the values of each part against its manifest, on the verdict just recorded.
fn grade_part_values(
    dest: &dyn crate::destination::Destination,
    export: &ExportConfig,
    display_name: &str,
    due: &[PromisedRun],
    all_results: &mut [ExportVerdict],
    hard_failures: &mut Vec<String>,
) {
    if export.format == crate::config::FormatType::Csv
        && let Some(ev) = all_results.last_mut()
    {
        ev.verification.failures.push(
            crate::pipeline::validate_manifest::Failure::ValueCheckNotAvailable {
                format: export.format.label().into(),
            },
        );
    }
    match crate::pipeline::value_readback::validate_manifest_checksums(dest, "", due) {
        Ok(found) => {
            use crate::pipeline::validate_manifest::Failure;
            use crate::pipeline::value_readback::ReadbackFault;
            if let Some(ev) = all_results.last_mut()
                && seeded!("uncompared-parts-unsaid", false, found.uncompared > 0)
            {
                ev.verification.failures.push(Failure::ChecksumNotRecorded {
                    parts: found.uncompared,
                    total: found.parts,
                });
            }
            for fault in found.faults {
                let Some(ev) = all_results.last_mut() else {
                    break;
                };
                ev.verification.passed = false;
                let failure = match fault {
                    ReadbackFault::AlteredPart(p) => p.into(),
                    ReadbackFault::ValueChecksum(d) => Failure::ValueChecksumMismatch {
                        detail: format!("export '{}': {}", display_name, d),
                    },
                    ReadbackFault::PartRowCount(d) => Failure::PartRowCountMismatch {
                        detail: format!("export '{}': {}", display_name, d),
                    },
                };
                if !ev.verification.failures.contains(&failure) {
                    ev.verification.failures.push(failure);
                }
            }
        }
        Err(e) => hard_failures.push(format!(
            "export '{}': value-checksum re-read could not complete: {:#}",
            display_name, e
        )),
    }
}

/// Verify ONE resolved prefix (an export's whole destination, or one table's sub-prefix of a `tables:` CDC stream) and append its verdict / failures; `ran_as` is the export name a run into it is recorded under, `None` for a change log.
#[allow(clippy::too_many_arguments)]
fn verify_one_prefix(
    expanded_dest: crate::config::DestinationConfig,
    display_name: String,
    ran_as: Option<String>,
    asked: &Asked<'_>,
    due: &[PromisedRun],
    run_cdc_pos_check: bool,
    drop_snapshot_untracked: bool,
    all_results: &mut Vec<ExportVerdict>,
    hard_failures: &mut Vec<String>,
) {
    let (export, target) = (asked.export, asked.target);
    let resolved_prefix = resolved_prefix_for_display(&expanded_dest);
    let recorded_as = ran_as
        .filter(|_| target.prefix_override.is_none())
        .map(|name| (name, expanded_dest.clone()));
    let dest = match crate::destination::create_destination(&expanded_dest) {
        Ok(d) => d,
        Err(e) => {
            hard_failures.push(format!(
                "export '{}' (prefix: {}): could not open destination: {:#}",
                display_name, resolved_prefix, e
            ));
            return;
        }
    };
    if !dest.capabilities().commit_protocol.leaves_objects_at_rest() {
        log::info!(
            "export '{}': streaming destination, skipping (nothing to verify)",
            display_name
        );
        return;
    }
    match verify_with_due(asked.warehouses, &*dest, "", target.depth, due) {
        Ok(mut v) => {
            v.enforce_content_policy(export.verify.requires_content());
            if drop_snapshot_untracked {
                v.failures.retain(|f| {
                    !matches!(
                        f,
                        crate::pipeline::validate_manifest::Failure::UntrackedObject { key, .. }
                            if key.starts_with("snapshot/")
                    )
                });
            }
            if target.prefix_override.is_some() {
                v.require_manifest_present(&resolved_prefix);
            } else if let Some(window) = &export.partition_window {
                v.require_partition_delivered(&resolved_prefix, &window.parent);
            } else if !due.is_empty() {
                v.require_recorded_delivery(&resolved_prefix, &export.name);
            }
            let delivered = v.manifest_found || !due.is_empty();
            let way_out = asked.way_out.clone().map(|way| match delivered {
                true => way,
                false => way.of_an_undelivered(),
            });
            let manifest_verified = v.manifest_found && v.passed;
            all_results.push(ExportVerdict {
                name: display_name.clone(),
                resolved_prefix,
                verification: v,
                recorded_as,
                way_out,
            });
            if target.depth.runs_part_download()
                && run_cdc_pos_check
                && export.format == crate::config::FormatType::Parquet
            {
                grade_positions(&*dest, &display_name, all_results, hard_failures);
            }
            if target.depth.runs_part_download() && manifest_verified {
                grade_part_values(
                    &*dest,
                    export,
                    &display_name,
                    due,
                    all_results,
                    hard_failures,
                );
            }
        }
        Err(e) => {
            hard_failures.push(format!(
                "export '{}' (prefix: {}): verify_at_destination failed: {:#}",
                display_name, resolved_prefix, e
            ));
        }
    }
}

/// One line under the findings that lost rows: how this export delivers them again.
fn render_way_out(h: &mut impl std::io::Write, r: &ExportVerdict) -> std::io::Result<()> {
    match r.way_out() {
        Some(way) => writeln!(h, "  way out:   restore the files from a copy, or: {way}"),
        None => Ok(()),
    }
}

/// Render the text verdicts to `h`.
fn render_pretty(
    h: &mut impl std::io::Write,
    results: &[ExportVerdict],
    hard_failures: &[String],
) -> std::io::Result<()> {
    for r in results {
        writeln!(h, "── {} ──", crate::redact::one_line(&r.name))?;
        writeln!(
            h,
            "  prefix:    {}",
            crate::redact::one_line(&r.resolved_prefix)
        )?;
        let v = &r.verification;
        writeln!(h, "  depth:     {}", v.depth_level)?;
        if v.legacy_run {
            writeln!(
                h,
                "  status:    legacy_run (no manifest at this prefix — a pre-0.7.0 export, \
                 or nothing was ever written here)"
            )?;
            continue;
        }
        if !v.manifest_found {
            writeln!(h, "  status:    NO MANIFEST")?;
            for failure in &v.failures {
                writeln!(h, "  failure:   [{}] {}", failure.error_code(), failure)?;
            }
            render_way_out(h, r)?;
            continue;
        }
        writeln!(
            h,
            "  status:    {}",
            if v.passed { "PASSED" } else { "FAILED" }
        )?;
        writeln!(
            h,
            "  parts:     {} verified ({} md5, {} size-only), {} failed",
            v.parts_verified,
            v.parts_md5_verified,
            v.parts_verified - v.parts_md5_verified,
            v.parts_failed
        )?;
        writeln!(
            h,
            "  _SUCCESS:  {}",
            if v.success_marker_consistent {
                "consistent"
            } else if v.failures.iter().any(|f| matches!(
                f,
                crate::pipeline::validate_manifest::Failure::SuccessMarkerStale { .. }
                    | crate::pipeline::validate_manifest::Failure::SuccessMarkerMalformed { .. }
                    | crate::pipeline::validate_manifest::Failure::SuccessMarkerReadError { .. }
            )) {
                "INCONSISTENT (see failures)"
            } else {
                "absent (no signal)"
            }
        )?;
        writeln!(
            h,
            "  manifest:  {}",
            if v.manifest_self_consistent {
                "self-consistent"
            } else {
                "INCONSISTENT (see failures)"
            }
        )?;
        for failure in &v.failures {
            let label = if failure.is_fatal() {
                "failure:"
            } else {
                "warning:"
            };
            writeln!(h, "  {}   [{}] {}", label, failure.error_code(), failure)?;
        }
        render_way_out(h, r)?;
    }

    if !hard_failures.is_empty() {
        writeln!(h)?;
        writeln!(h, "── errors ──")?;
        for e in hard_failures {
            writeln!(h, "  {}", e)?;
        }
    }
    h.flush()
}

/// Serialize one [`ManifestVerificationFailure`] to JSON with its stable `RIVET_VERIFY_*` code injected next to `kind`.
fn failure_json(f: &crate::pipeline::validate_manifest::Failure) -> serde_json::Value {
    let mut value = serde_json::json!(f);
    if let Some(obj) = value.as_object_mut() {
        obj.insert(
            "code".to_string(),
            serde_json::Value::String(f.error_code().to_string()),
        );
    }
    value
}

/// Serialize a [`ManifestVerification`] to JSON, replacing the derive's plain `failures` array with one whose entries each carry their `RIVET_VERIFY_*` `code`.
fn verification_json(v: &ManifestVerification) -> serde_json::Value {
    let mut value = serde_json::json!(v);
    if let Some(obj) = value.as_object_mut() {
        let failures: Vec<serde_json::Value> = v.failures.iter().map(failure_json).collect();
        obj.insert("failures".to_string(), serde_json::Value::Array(failures));
    }
    value
}

fn render_json(
    results: &[ExportVerdict],
    hard_failures: &[String],
    out_path: Option<String>,
) -> Result<()> {
    let warnings: Vec<serde_json::Value> = results
        .iter()
        .flat_map(|r| {
            r.verification
                .failures
                .iter()
                .filter(|f| !f.is_fatal())
                .map(move |f| {
                    serde_json::json!({
                        "export_name": r.name,
                        "warning": failure_json(f),
                    })
                })
        })
        .collect();

    let payload = serde_json::json!({
        "exports": results
            .iter()
            .map(|r| {
                serde_json::json!({
                    "export_name": r.name,
                    "resolved_prefix": r.resolved_prefix,
                    "verification": verification_json(&r.verification),
                    "way_out": r.way_out(),
                })
            })
            .collect::<Vec<_>>(),
        "warnings": warnings,
        "errors": hard_failures,
    });
    let serialized =
        serde_json::to_string_pretty(&payload).or_code(&codes::INTERNAL_RUN_INVARIANT)?;
    match out_path {
        Some(p) => {
            crate::private_file::write(Path::new(&p), &serialized)
                .or_code(&codes::CLI_OUTPUT_UNWRITABLE)?;
            log::info!("rivet validate: wrote JSON report to {}", p);
        }
        None => {
            println!("{}", serialized);
        }
    }
    Ok(())
}

#[cfg(any(test, feature = "testkit"))]
/// Fixtures the validate tests share with the tests that grade a source read-back over the real engines.
pub mod test_support {
    use crate::error::Result;
    use crate::manifest::{
        MANIFEST_VERSION, ManifestDestination, ManifestPart, ManifestSource, ManifestStatus,
        RunManifest,
    };
    use crate::pipeline::validate_cmd::ExportVerdict;
    use crate::pipeline::validate_manifest::ManifestVerification;
    use anyhow::OrCode as _;
    use std::path::Path;

    pub fn success_manifest(parts: Vec<ManifestPart>) -> Result<RunManifest> {
        let row_count: i64 = parts.iter().map(|p| p.rows).sum();
        let part_count = u32::try_from(parts.len()).map_err(anyhow::Error::uncoded)?;
        Ok(RunManifest {
            split_window: None,
            checksum_render: None,
            row_hash: None,
            mode: "batch".to_string(),
            manifest_version: MANIFEST_VERSION,
            run_id: "r-validate-cmd".into(),
            export_name: "orders".into(),
            export_family: String::new(),
            started_at: "2026-06-09T12:00:00Z".into(),
            finished_at: "2026-06-09T12:01:00Z".into(),
            status: ManifestStatus::Success,
            source: ManifestSource {
                engine: "postgres".into(),
                schema: Some("public".into()),
                table: Some("orders".into()),
                extraction: None,
            },
            destination: ManifestDestination {
                kind: "local".into(),
                uri: "file:///tmp/out".into(),
            },
            format: "parquet".into(),
            compression: "zstd".into(),
            schema_fingerprint: "xxh3:0123456789abcdef".into(),
            row_count,
            part_count,
            parts,
            column_checksums: None,
            checksum_key_column: None,
            nulled_cells: None,
            filled_columns: None,
            renamed_columns: None,
        })
    }

    /// Land `manifest.json` + `_SUCCESS` at `prefix` via the public writer surface.
    pub fn stage_dataset(prefix: &Path, m: &RunManifest) -> Result<()> {
        std::fs::create_dir_all(prefix).or_code(&crate::error::codes::RUN_PART_NOT_WRITTEN)?;
        let dest = crate::destination::create_destination(&crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some(prefix.to_string_lossy().into_owned()),
            ..Default::default()
        })?;
        crate::pipeline::manifest_writer::write_manifest(&*dest, m)?;
        Ok(())
    }

    /// A bare verdict for `export` at `uri`, recorded or not.
    pub fn bare_verdict(export: &str, uri: &str, recorded: bool) -> ExportVerdict {
        ExportVerdict {
            name: export.into(),
            resolved_prefix: "out".into(),
            verification: ManifestVerification::legacy(),
            recorded_as: recorded.then(|| {
                let dest = crate::config::DestinationConfig {
                    path: Some(uri.trim_start_matches("file://").to_string()),
                    ..Default::default()
                };
                (export.to_string(), dest)
            }),
            way_out: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::config::{Config, ExportConfig};
    use crate::pipeline::due_delivery::{DueLedger, WayOut};
    use crate::pipeline::test_warehouse::TEST_WAREHOUSES;
    use crate::pipeline::validate_cmd::test_support::*;
    use crate::pipeline::validate_cmd::{
        Asked, ExportVerdict, ValidateOutputFormat, ValidateTarget, grade_against_source,
        ledger_of, nothing_to_validate, render_pretty, report_unexpanded_partitions,
        resolved_prefix_for_display, run_validate_command, settle_recorded_deliveries,
        verdict_fails_exit, verify_export,
    };
    use crate::pipeline::validate_manifest::{ManifestVerification, ValidateDepth};
    use chrono::NaiveDate;
    use std::path::Path;

    #[test]
    fn target_default_uses_today() {
        let target = ValidateTarget::default();
        let ctx = target.placeholder_context("orders");
        assert_eq!(ctx.date, Some(chrono::Utc::now().date_naive()));
        assert_eq!(ctx.export_name, "orders");
        assert!(ctx.run_id.is_none());
    }

    #[test]
    fn target_with_date_overrides_today() {
        let target = ValidateTarget {
            date: Some(NaiveDate::from_ymd_opt(2026, 5, 21).unwrap()),
            ..Default::default()
        };
        let ctx = target.placeholder_context("orders");
        assert_eq!(ctx.date, NaiveDate::from_ymd_opt(2026, 5, 21));
        assert!(ctx.run_id.is_none());
    }

    #[test]
    fn target_composes_date_and_run_id() {
        let target = ValidateTarget {
            date: Some(NaiveDate::from_ymd_opt(2026, 5, 21).unwrap()),
            run_id: Some("r-abc123".into()),
            prefix_override: None,
            ..Default::default()
        };
        let ctx = target.placeholder_context("orders");
        assert_eq!(ctx.date, NaiveDate::from_ymd_opt(2026, 5, 21));
        assert_eq!(ctx.run_id.as_deref(), Some("r-abc123"));
    }

    #[test]
    fn resolved_prefix_prefers_cloud_prefix_over_path() {
        let dest = crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::S3,
            prefix: Some("exports/2026-05-21/orders/".into()),
            path: Some("/scratch".into()),
            ..Default::default()
        };
        assert_eq!(
            resolved_prefix_for_display(&dest),
            "exports/2026-05-21/orders/",
        );
    }

    #[test]
    fn resolved_prefix_falls_back_to_path_when_prefix_missing() {
        let dest = crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            prefix: None,
            path: Some("/data/out".into()),
            ..Default::default()
        };
        assert_eq!(resolved_prefix_for_display(&dest), "/data/out");
    }

    use crate::pipeline::validate_manifest::Failure as VFailure;

    /// Verdict shape `verify_at_destination` returns when `manifest.json` exists but cannot be read.
    fn read_error_verdict() -> ManifestVerification {
        ManifestVerification {
            legacy_run: false,
            failures: vec![VFailure::ManifestReadError {
                detail: "permission denied".into(),
            }],
            ..ManifestVerification::legacy()
        }
    }

    /// A verdict over lost rows ends with the way out of its export; one that lost none, or has no way out, prints none.
    #[test]
    fn only_lost_rows_are_followed_by_the_way_out_of_the_mode() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = write_cfg(dir.path(), &dir.path().join("out"));
        let config = Config::load_with_params(cfg.to_str().unwrap(), None).unwrap();
        let way = WayOut::of(&config, "c.yaml", &config.exports[0]);
        let missing = || VFailure::PartMissing {
            part_id: 0,
            path: "part-0.parquet".into(),
        };
        let untracked = || VFailure::UntrackedObject {
            key: "stray.parquet".into(),
            size_bytes: 1,
        };
        let unread = || VFailure::ManifestReadError {
            detail: "permission denied".into(),
        };
        let printed = |failure: VFailure, way_out: Option<WayOut>| {
            let verdict = ExportVerdict {
                verification: ManifestVerification {
                    legacy_run: false,
                    manifest_found: true,
                    failures: vec![failure],
                    ..ManifestVerification::legacy()
                },
                way_out,
                ..bare_verdict("orders", "file:///data/out", false)
            };
            let mut out: Vec<u8> = Vec::new();
            render_pretty(&mut out, &[verdict], &[]).unwrap();
            String::from_utf8(out).unwrap()
        };
        let line = format!(
            "  way out:   restore the files from a copy, or: {}\n",
            way.told()
        );
        let text = printed(missing(), Some(way.clone()));
        assert!(text.contains(&line), "{text}");
        for kept in [untracked(), unread()] {
            let text = printed(kept, Some(way.clone()));
            assert!(!text.contains("way out:"), "{text}");
        }
        assert!(!printed(missing(), None).contains("way out:"));
    }

    #[test]
    fn exit_gate_counts_manifest_read_error_as_failure() {
        assert!(verdict_fails_exit(&read_error_verdict()));
    }

    #[test]
    fn exit_gate_keeps_legacy_run_at_zero() {
        assert!(!verdict_fails_exit(&ManifestVerification::legacy()));
    }

    #[test]
    fn a_name_with_line_breaks_forges_no_line_of_the_report() {
        let mut verdict = bare_verdict("bad\n── good ──\n  status:    PASSED", "", false);
        verdict.resolved_prefix = "out/bad\n── good ──".into();
        let mut out = Vec::new();
        render_pretty(&mut out, &[verdict], &[]).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert_eq!(text.lines().count(), 4, "{text}");
        assert!(text.contains(r"bad\n── good ──\n  status:"), "{text}");
    }

    /// The legacy verdict says what the check ESTABLISHED.
    #[test]
    fn the_legacy_verdict_names_both_causes_and_asserts_neither() {
        let verdict = ExportVerdict {
            name: "orders".into(),
            resolved_prefix: "./output/orders/".into(),
            verification: ManifestVerification::legacy(),
            recorded_as: None,
            way_out: None,
        };
        let mut out: Vec<u8> = Vec::new();
        render_pretty(&mut out, std::slice::from_ref(&verdict), &[]).unwrap();
        let text = String::from_utf8(out).expect("render is utf8");

        assert!(
            text.contains("no manifest at this prefix"),
            "the line must state what was OBSERVED: {text}"
        );
        assert!(
            text.contains("or nothing was ever written here"),
            "…and the cause the old wording denied by omission: {text}"
        );
    }

    /// A verdict without a manifest names each failure and stops there; one with a manifest does not say it is missing; the errors come last, and only when there are any.
    #[test]
    fn the_report_names_a_missing_manifest_and_the_errors() {
        let text = |found: bool, errors: &[String]| {
            let verdict = ExportVerdict {
                name: "orders".into(),
                resolved_prefix: "./out/".into(),
                verification: ManifestVerification {
                    manifest_found: found,
                    ..read_error_verdict()
                },
                recorded_as: None,
                way_out: None,
            };
            let mut out: Vec<u8> = Vec::new();
            render_pretty(&mut out, &[verdict], errors).unwrap();
            String::from_utf8(out).expect("render is utf8")
        };
        let missing = text(false, &[]);
        assert!(missing.contains("status:    NO MANIFEST\n"), "{missing}");
        assert!(missing.contains("permission denied"), "{missing}");
        assert!(!missing.contains("── errors ──"), "{missing}");
        let found = text(true, &["orders: no such bucket".into()]);
        assert!(!found.contains("NO MANIFEST"), "{found}");
        assert!(
            found.ends_with("\n── errors ──\n  orders: no such bucket\n"),
            "{found}"
        );
    }

    #[test]
    fn exit_gate_keeps_advisory_untracked_at_zero() {
        let v = ManifestVerification {
            manifest_found: true,
            legacy_run: false,
            passed: true,
            parts_verified: 1,
            failures: vec![VFailure::UntrackedObject {
                key: "stray.parquet".into(),
                size_bytes: 9,
            }],
            ..ManifestVerification::legacy()
        };
        assert!(!verdict_fails_exit(&v));
    }

    #[test]
    fn exit_gate_counts_fatal_failure_on_found_manifest() {
        let v = ManifestVerification {
            manifest_found: true,
            legacy_run: false,
            failures: vec![VFailure::PartMissing {
                part_id: 1,
                path: "part-000001.parquet".into(),
            }],
            ..ManifestVerification::legacy()
        };
        assert!(verdict_fails_exit(&v));
    }

    #[test]
    fn value_checksum_mismatch_flips_verdict_and_fails_exit_gate() {
        let reclassified = ManifestVerification {
            manifest_found: true,
            legacy_run: false,
            passed: false,
            failures: vec![VFailure::ValueChecksumMismatch {
                detail: "export 'e': column 'id' checksum differs".into(),
            }],
            ..ManifestVerification::legacy()
        };
        assert!(
            verdict_fails_exit(&reclassified),
            "a value-checksum mismatch must fail the exit gate (exit 3), not pass silently"
        );

        let not_reclassified = ManifestVerification {
            manifest_found: true,
            legacy_run: false,
            passed: true,
            failures: vec![VFailure::ValueChecksumMismatch {
                detail: "same corruption, left in hard_failures".into(),
            }],
            ..ManifestVerification::legacy()
        };
        assert!(
            !verdict_fails_exit(&not_reclassified),
            "with passed still true the gate wrongly passes — this is exactly bug #104"
        );
    }

    use crate::manifest::{ManifestPart, ManifestStatus, PartStatus};

    /// Config with a single export pointing at `prefix`.
    fn write_cfg(dir: &Path, prefix: &Path) -> std::path::PathBuf {
        let cfg = dir.join("rivet.yaml");
        let yaml = format!(
            "source:\n  type: postgres\n  url: postgresql://nobody@localhost/nope\nexports:\n  - name: orders\n    query: \"SELECT 1\"\n    mode: full\n    format: parquet\n    destination:\n      type: local\n      path: \"{}\"\n",
            prefix.to_string_lossy()
        );
        std::fs::write(&cfg, yaml).unwrap();
        cfg
    }

    /// In-process twin of the live roast test (tests/roast_validate_exit.rs).
    #[cfg(unix)]
    #[test]
    fn unreadable_manifest_fails_the_command() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        stage_dataset(&prefix, &success_manifest(Vec::new()).unwrap()).unwrap();
        let cfg = write_cfg(dir.path(), &prefix);

        let manifest_path = prefix.join(crate::manifest::MANIFEST_FILENAME);
        std::fs::set_permissions(&manifest_path, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::read(&manifest_path).is_ok() {
            return crate::skip_log::skip_live("running as root: file modes are ignored");
        }

        let report = dir.path().join("report.json");
        let err = run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
            ValidateTarget::default(),
        )
        .expect_err("an unreadable manifest is an explicit failure, not exit 0");
        assert!(
            format!("{err:#}").contains("could not be verified"),
            "got: {err:#}"
        );
        assert!(
            crate::error::code_of(&err) != Some(crate::error::codes::VALIDATE_FAILED),
            "a read error must not be classed as data-integrity (exit 3): {err:#}"
        );

        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
        let verification = &json["exports"][0]["verification"];
        assert_eq!(verification["manifest_found"], false);
        assert_eq!(verification["legacy_run"], false);
        assert_eq!(verification["failures"][0]["kind"], "manifest_read_error");
    }

    /// `rivet validate` refuses an unmeetable `verify: content` where `--depth` reads the parts, and passes `light`.
    #[test]
    fn unmeetable_content_verify_is_refused_only_where_the_depth_reads_parts() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        stage_dataset(&prefix, &success_manifest(Vec::new()).unwrap()).unwrap();
        let cfg = write_cfg(dir.path(), &prefix);
        let yaml = std::fs::read_to_string(&cfg).unwrap();
        std::fs::write(
            &cfg,
            yaml.replace("    mode: full\n", "    mode: full\n    verify: content\n"),
        )
        .unwrap();
        let run = |depth| {
            run_validate_command(
                crate::pipeline::TEST_ASSEMBLY,
                cfg.to_str().unwrap(),
                Some("orders"),
                ValidateOutputFormat::Pretty,
                ValidateTarget {
                    depth,
                    ..Default::default()
                },
            )
        };

        for depth in [ValidateDepth::Sample, ValidateDepth::Full] {
            let err = run(depth).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE", 1);
        }
        run(ValidateDepth::Light).expect("`light` reads no part, so nothing is unmeetable");
    }

    #[test]
    fn untracked_surplus_alone_keeps_exit_zero() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        stage_dataset(&prefix, &success_manifest(Vec::new()).unwrap()).unwrap();
        std::fs::write(prefix.join("rogue.parquet"), b"XX").unwrap();
        let cfg = write_cfg(dir.path(), &prefix);

        let report = dir.path().join("report.json");
        run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
            ValidateTarget::default(),
        )
        .expect("advisory untracked surplus must not flip the exit code");

        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
        let verification = &json["exports"][0]["verification"];
        assert_eq!(verification["passed"], true);
        assert_eq!(verification["failures"][0]["kind"], "untracked_object");

        let warnings = json["warnings"].as_array().expect("warnings array present");
        assert_eq!(warnings.len(), 1, "the untracked surplus is one warning");
        assert_eq!(warnings[0]["export_name"], "orders");
        assert_eq!(warnings[0]["warning"]["kind"], "untracked_object");
        assert_eq!(warnings[0]["warning"]["key"], "rogue.parquet");
    }

    #[test]
    fn json_warnings_array_is_empty_when_no_advisory_failures() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        stage_dataset(&prefix, &success_manifest(Vec::new()).unwrap()).unwrap();
        let cfg = write_cfg(dir.path(), &prefix);

        let report = dir.path().join("report.json");
        run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
            ValidateTarget::default(),
        )
        .expect("a clean dataset must pass");

        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
        assert_eq!(
            json["warnings"]
                .as_array()
                .expect("warnings array present")
                .len(),
            0,
            "no surplus → no warnings"
        );
    }

    #[test]
    fn multiplex_cdc_validates_each_table_sub_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("cdc");
        stage_dataset(&base.join("alpha"), &success_manifest(Vec::new()).unwrap()).unwrap();
        stage_dataset(&base.join("beta"), &success_manifest(Vec::new()).unwrap()).unwrap();
        let cfg = write_multiplex_cfg(dir.path(), &base);

        let report = dir.path().join("report.json");
        run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            None,
            ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
            ValidateTarget {
                depth: ValidateDepth::Sample,
                ..Default::default()
            },
        )
        .expect("both table sub-prefixes are complete — the stream must validate");

        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
        let names: Vec<&str> = json["exports"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["export_name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["cdc/alpha", "cdc/beta"], "per-table descent");
        for e in json["exports"].as_array().unwrap() {
            assert_eq!(e["verification"]["passed"], true, "each table passes");
        }
    }

    fn write_multiplex_cfg(dir: &Path, base: &Path) -> std::path::PathBuf {
        let cfg = dir.join("rivet-cdc.yaml");
        let yaml = format!(
            "source:\n  type: mysql\n  url: mysql://nobody@localhost/nope\nexports:\n  - name: cdc\n    tables: [alpha, beta]\n    mode: cdc\n    format: parquet\n    cdc:\n      server_id: 1\n      checkpoint: /tmp/ck_mx\n    destination:\n      type: local\n      path: \"{}\"\n",
            base.to_string_lossy()
        );
        std::fs::write(&cfg, yaml).unwrap();
        cfg
    }

    #[test]
    fn single_table_cdc_certifies_snapshot_and_hides_its_untracked() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("cdc");
        stage_dataset(&base, &success_manifest(Vec::new()).unwrap()).unwrap();
        stage_dataset(
            &base.join("snapshot"),
            &success_manifest(Vec::new()).unwrap(),
        )
        .unwrap();
        let cfg = write_single_cdc_cfg(dir.path(), &base);

        let report = dir.path().join("report.json");
        run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            None,
            ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
            ValidateTarget {
                depth: ValidateDepth::Sample,
                ..Default::default()
            },
        )
        .expect("snapshot + change datasets are complete");

        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
        let exports = json["exports"].as_array().unwrap();
        let names: Vec<&str> = exports
            .iter()
            .map(|e| e["export_name"].as_str().unwrap())
            .collect();
        assert!(
            names.contains(&"cdc/snapshot"),
            "snapshot certified: {names:?}"
        );
        assert!(names.contains(&"cdc"), "change-prefix verdict: {names:?}");
        let change = exports.iter().find(|e| e["export_name"] == "cdc").unwrap();
        let failures = change["verification"]["failures"].as_array().unwrap();
        assert!(
            failures.iter().all(|f| f["kind"] != "untracked_object"),
            "snapshot files must not read as untracked surplus: {failures:?}"
        );
    }

    fn write_single_cdc_cfg(dir: &Path, base: &Path) -> std::path::PathBuf {
        let cfg = dir.join("rivet-single-cdc.yaml");
        let yaml = format!(
            "source:\n  type: mysql\n  url: mysql://nobody@localhost/nope\nexports:\n  - name: cdc\n    table: t\n    mode: cdc\n    format: parquet\n    cdc:\n      initial: snapshot\n      server_id: 1\n      checkpoint: ./ck\n    destination:\n      type: local\n      path: \"{}\"\n",
            base.to_string_lossy()
        );
        std::fs::write(&cfg, yaml).unwrap();
        cfg
    }

    #[test]
    fn missing_part_fails_the_command() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        let m = success_manifest(vec![ManifestPart {
            part_id: 1,
            path: "part-000001.parquet".into(),
            rows: 10,
            size_bytes: 4,
            content_fingerprint: "xxh3:1111111111111111".into(),
            content_md5: String::new(),
            status: PartStatus::Committed,
        }])
        .unwrap();
        stage_dataset(&prefix, &m).unwrap();
        let cfg = write_cfg(dir.path(), &prefix);

        let err = run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(None),
            ValidateTarget::default(),
        )
        .expect_err("a missing committed part must fail verification");
        assert!(
            format!("{err:#}").contains("1 export(s) failed verification"),
            "got: {err:#}"
        );
    }

    /// `--prefix` at a real, complete dataset still passes.
    #[test]
    fn prefix_override_with_real_manifest_passes() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        stage_dataset(&prefix, &success_manifest(Vec::new()).unwrap()).unwrap();
        let cfg = write_cfg(dir.path(), &prefix);

        run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(None),
            ValidateTarget {
                prefix_override: Some(prefix.to_string_lossy().into_owned()),
                ..Default::default()
            },
        )
        .expect("a real dataset under a pinned --prefix must pass");
    }

    /// `--prefix` at a never-written directory FAILS (exit non-zero).
    #[test]
    fn prefix_override_at_absent_manifest_fails() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_prefix = dir.path().join("cfg_dest");
        std::fs::create_dir_all(&cfg_prefix).unwrap();
        let cfg = write_cfg(dir.path(), &cfg_prefix);
        let empty_prefix = dir.path().join("never_written");
        std::fs::create_dir_all(&empty_prefix).unwrap();

        let report = dir.path().join("report.json");
        let err = run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
            ValidateTarget {
                prefix_override: Some(empty_prefix.to_string_lossy().into_owned()),
                ..Default::default()
            },
        )
        .expect_err("a never-written prefix pinned via --prefix must fail, not legacy-pass");
        assert!(
            format!("{err:#}").contains("1 export(s) failed verification"),
            "got: {err:#}"
        );

        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
        let verification = &json["exports"][0]["verification"];
        assert_eq!(verification["manifest_found"], false);
        assert_eq!(verification["legacy_run"], false);
        assert_eq!(
            verification["failures"][0]["kind"],
            "manifest_required_but_absent"
        );
    }

    /// A `partition_by` export whose source cannot be read is refused with its cause and a remedy that works without the source.
    #[test]
    fn a_partitioned_export_with_an_unreadable_source_is_refused_and_its_remedy_works() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("out");
        let yaml = format!(
            "source:\n  type: postgres\n  url: postgresql://nobody@127.0.0.1:1/nope\nexports:\n  - name: events\n    table: events\n    mode: full\n    format: parquet\n    partition_by: created_at\n    destination:\n      type: local\n      path: \"{}/{{partition}}\"\n",
            root.to_string_lossy()
        );
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(&cfg, yaml).unwrap();

        let err = run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("events"),
            ValidateOutputFormat::Json(None),
            ValidateTarget::default(),
        )
        .expect_err("an unreadable source cannot list the partitions");
        let text = format!("{err:#}");
        assert!(
            text.contains("validate could not list the partitions of a `partition_by` export")
                && text.contains(
                    "rivet validate -c <config> --export <name> --prefix <partition directory>"
                ),
            "the refusal names its cause and its remedy: {text}"
        );
        assert!(
            crate::error::error_code(&err).is_some(),
            "the refusal is coded: {text}"
        );

        let partition = root.join("created_at=2026-03-01");
        stage_dataset(&partition, &success_manifest(Vec::new()).unwrap()).unwrap();
        run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("events"),
            ValidateOutputFormat::Json(None),
            ValidateTarget {
                prefix_override: Some(partition.to_string_lossy().into_owned()),
                ..Default::default()
            },
        )
        .expect("the remedy verifies one partition with the source unreachable");
    }

    /// Without `--prefix`, an absent manifest stays the benign M6 legacy-run pass (exit 0).
    #[test]
    fn absent_manifest_without_prefix_override_stays_legacy_pass() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        std::fs::create_dir_all(&prefix).unwrap();
        let cfg = write_cfg(dir.path(), &prefix);

        run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(None),
            ValidateTarget::default(),
        )
        .expect("an absent manifest with no pinned --prefix is a legacy pass (exit 0)");
    }

    /// Stage a dataset that passes sections 1-5 (manifest reads + is self-consistent, the single part is present at the recorded size, `_SUCCESS` matches) **but** records a non-empty `column_checksums`, so the Form B re-read is *reachable*.
    fn stage_dataset_form_b_would_fail(prefix: &Path) {
        std::fs::create_dir_all(prefix).unwrap();
        let part_body: &[u8] = b"AAAA";
        std::fs::write(prefix.join("part-000001.parquet"), part_body).unwrap();

        let mut m = success_manifest(vec![ManifestPart {
            part_id: 1,
            path: "part-000001.parquet".into(),
            rows: 1,
            size_bytes: u64::try_from(part_body.len()).unwrap(),
            content_fingerprint: "xxh3:1111111111111111".into(),
            content_md5: String::new(),
            status: PartStatus::Committed,
        }])
        .unwrap();
        m.column_checksums = Some(vec![crate::manifest::ColumnChecksum {
            name: "id".into(),
            checksum: "0".into(),
        }]);
        stage_dataset(prefix, &m).unwrap();
    }

    #[test]
    fn sample_depth_does_not_run_form_b() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        stage_dataset_form_b_would_fail(&prefix);
        let cfg = write_cfg(dir.path(), &prefix);

        let report = dir.path().join("report.json");
        run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
            ValidateTarget {
                depth: ValidateDepth::Sample,
                ..Default::default()
            },
        )
        .expect("sample depth skips Form B, so a non-Parquet part still passes");

        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
        let verification = &json["exports"][0]["verification"];
        assert_eq!(verification["passed"], true);
        assert_eq!(verification["parts_verified"], 1, "sample reconciles parts");
        assert_eq!(verification["depth_level"], "sample");
    }

    #[test]
    fn full_depth_runs_form_b() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        stage_dataset_form_b_would_fail(&prefix);
        let cfg = write_cfg(dir.path(), &prefix);

        let err = run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(None),
            ValidateTarget {
                depth: ValidateDepth::Full,
                ..Default::default()
            },
        )
        .expect_err("full depth runs Form B, which fails on a non-Parquet part");
        assert!(
            format!("{err:#}").contains("1 export(s) failed verification"),
            "got: {err:#}"
        );
    }

    #[test]
    fn json_report_carries_failure_code_and_depth_level() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        let m = success_manifest(vec![ManifestPart {
            part_id: 1,
            path: "part-000001.parquet".into(),
            rows: 10,
            size_bytes: 4,
            content_fingerprint: "xxh3:1111111111111111".into(),
            content_md5: String::new(),
            status: PartStatus::Committed,
        }])
        .unwrap();
        stage_dataset(&prefix, &m).unwrap();
        let cfg = write_cfg(dir.path(), &prefix);

        let report = dir.path().join("report.json");
        let _ = run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
            ValidateTarget {
                depth: ValidateDepth::Sample,
                ..Default::default()
            },
        )
        .expect_err("a missing part fails the command");

        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
        let verification = &json["exports"][0]["verification"];
        assert_eq!(verification["depth_level"], "sample");
        let failure = &verification["failures"][0];
        assert_eq!(failure["kind"], "part_missing");
        assert_eq!(failure["code"], "RIVET_VERIFY_PART_MISSING");
        assert_eq!(failure["part_id"], 1);
    }

    #[test]
    fn json_warning_entry_also_carries_its_code() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("out");
        stage_dataset(&prefix, &success_manifest(Vec::new()).unwrap()).unwrap();
        std::fs::write(prefix.join("rogue.parquet"), b"XX").unwrap();
        let cfg = write_cfg(dir.path(), &prefix);

        let report = dir.path().join("report.json");
        run_validate_command(
            crate::pipeline::TEST_ASSEMBLY,
            cfg.to_str().unwrap(),
            Some("orders"),
            ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
            ValidateTarget::default(),
        )
        .expect("advisory untracked surplus must not flip the exit code");

        let json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
        let warning = &json["warnings"][0]["warning"];
        assert_eq!(warning["kind"], "untracked_object");
        assert_eq!(warning["code"], "RIVET_VERIFY_UNTRACKED_OBJECT");
        assert_eq!(json["exports"][0]["verification"]["depth_level"], "full");
    }

    /// An export `--depth source` did not read against the source fails the run as could-not-verify, never exit 0.
    #[test]
    fn an_export_the_source_did_not_read_back_is_unverified() {
        let cfg = serde_yaml_ng::from_str::<Config>(
            "source:\n  type: postgres\n  url: postgresql://localhost/db\nexports:\n\
             \x20 - { name: inc, table: t, mode: incremental, cursor_column: u, format: parquet, destination: { type: local, path: /tmp/x } }\n\
             \x20 - { name: day, table: t, mode: full, format: parquet, destination: { type: local, path: /tmp/x } }\n\
             \x20 - { name: gone, table: t, mode: full, format: parquet, destination: { type: local, path: /tmp/x } }\n",
        )
        .expect("a config");
        let passing_elsewhere = |name: &str| {
            let mut verdict = bare_verdict(name, "u", false);
            verdict.verification.manifest_found = true;
            verdict.verification.passed = true;
            verdict
        };
        let gone = bare_verdict("gone", "u", false);
        let mut results = vec![passing_elsewhere("inc"), passing_elsewhere("day"), gone];
        let mut hard = Vec::new();
        grade_against_source(
            crate::pipeline::TEST_ENGINES,
            &cfg,
            Path::new("."),
            &cfg.exports,
            &ValidateTarget::default(),
            &mut results,
            &mut hard,
        );
        assert!(hard.is_empty(), "{hard:?}");
        for r in &results {
            let v = &r.verification;
            assert!(verdict_fails_exit(v), "{}: {v:?}", r.name);
            assert!(!v.has_verified_wrong_failure(), "{}: {v:?}", r.name);
            assert!(
                v.failures
                    .iter()
                    .any(|f| matches!(f, VFailure::SourceReadbackNotAvailable { .. })),
                "{}: {v:?}",
                r.name
            );
        }
    }

    /// A delivery `--depth source` did not read back is could-not-verify, whatever advisory its verdict already carries.
    #[test]
    fn a_delivery_the_source_did_not_read_back_is_unverified_beside_every_advisory() {
        let inc = "mode: incremental\n    cursor_column: u\n    format: parquet";
        let full_csv = "mode: full\n    format: csv";
        let full = "mode: full\n    format: parquet";
        let split = "mode: full\n    format: parquet\n    partition_by: created_at";
        for (shape, keys, advisory) in [
            ("stray object", inc, Some("untracked_object")),
            ("csv parts", full_csv, Some("value_check_not_available")),
            ("zero dates", inc, Some("cells_written_as_null")),
            ("one partition by --prefix", split, None),
            (
                "a stray object under a failed run",
                full,
                Some("untracked_object"),
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let prefix = dir.path().join("out");
            let mut manifest = success_manifest(Vec::new()).unwrap();
            if keys == full_csv {
                manifest.format = "csv".into();
            }
            if advisory == Some("cells_written_as_null") {
                manifest.nulled_cells = Some([("d".to_string(), 2)].into());
            }
            if keys == full {
                manifest.status = ManifestStatus::Failed;
            }
            stage_dataset(&prefix, &manifest).unwrap();
            if advisory == Some("untracked_object") {
                std::fs::write(prefix.join("rogue.parquet"), b"XX").unwrap();
            }
            let path = if keys == split {
                format!("{}/{{partition}}", dir.path().display())
            } else {
                prefix.display().to_string()
            };
            let cfg = dir.path().join("rivet.yaml");
            std::fs::write(
                &cfg,
                format!(
                    "source:\n  type: postgres\n  url: postgresql://nobody@127.0.0.1:1/nope\nexports:\n  - name: orders\n    table: orders\n    {keys}\n    destination:\n      type: local\n      path: \"{path}\"\n"
                ),
            )
            .unwrap();
            let report = dir.path().join("report.json");
            let err = run_validate_command(
                crate::pipeline::TEST_ASSEMBLY,
                cfg.to_str().unwrap(),
                Some("orders"),
                ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
                ValidateTarget {
                    depth: ValidateDepth::Source,
                    prefix_override: (keys == split).then(|| prefix.display().to_string()),
                    ..Default::default()
                },
            )
            .expect_err("an export that was not read back is never exit 0");
            let text = std::fs::read_to_string(&report).unwrap();
            assert!(
                crate::error::code_of(&err) != Some(crate::error::codes::VALIDATE_FAILED),
                "{shape}: not verified wrong: {err:#}\n{text}"
            );
            assert_eq!(
                crate::error::code_of(&err).map(|c| c.id),
                Some(crate::error::codes::VALIDATE_UNVERIFIED.id),
                "{shape}: {err:#}"
            );
            let kinds = ["source_readback_not_available"]
                .into_iter()
                .chain(advisory);
            for kind in kinds {
                assert!(text.contains(kind), "{shape}: no {kind} in {text}");
            }
        }
    }

    /// A partition_by export with no partition in the source is could-not-verify at `--depth source` only.
    #[test]
    fn a_partition_export_with_no_partition_is_unverified_only_at_the_source_depth() {
        let cfg = Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\nexports:\n  - name: events\n    table: events\n    mode: full\n    format: parquet\n    partition_by: u\n    destination: { type: local, path: \"./events/{partition}\" }\n  - name: orders\n    table: orders\n    mode: full\n    format: parquet\n    destination: { type: local, path: ./orders }\n",
        )
        .unwrap();
        let declared = &cfg.exports;
        let orders = declared[1].clone();
        let mut bucket = declared[0].clone();
        bucket.name = "events__2026-01-01".into();
        bucket.partition_by = None;
        bucket.partition_window = Some(crate::config::PartitionSynth {
            parent: "events".into(),
            column: "u".into(),
            range: None,
        });
        let unread = |exports: &[ExportConfig]| {
            let mut failures = Vec::new();
            report_unexpanded_partitions(declared, exports, &mut failures);
            failures
        };

        for exports in [vec![], vec![orders.clone()]] {
            let failures = unread(&exports);
            assert_eq!(failures.len(), 1, "{failures:?}");
            assert_eq!(
                failures[0],
                "export 'events': the delivery was not read back against the source: `partition_by` found no rows in the source, so no partition was validated; check a delivered partition's files with `rivet validate --export events --prefix <partition directory>`"
            );
        }
        assert!(unread(&[bucket.clone(), orders.clone()]).is_empty());
        assert!(
            unread(declared).is_empty(),
            "--prefix keeps the declared export"
        );

        assert!(!nothing_to_validate(&[], ValidateDepth::Source));
        for depth in [
            ValidateDepth::Light,
            ValidateDepth::Sample,
            ValidateDepth::Full,
        ] {
            assert!(nothing_to_validate(&[], depth), "{depth:?}");
            assert!(!nothing_to_validate(std::slice::from_ref(&orders), depth));
        }
    }

    /// `--depth source` over a stdout destination is could-not-verify, and the other depths keep exit 0.
    #[test]
    fn a_stdout_export_is_unverified_only_when_the_source_depth_asks_to_read_it_back() {
        for mode in ["mode: full", "mode: incremental, cursor_column: u"] {
            let dir = tempfile::tempdir().unwrap();
            let cfg = dir.path().join("rivet.yaml");
            std::fs::write(
                &cfg,
                format!(
                    "source:\n  type: postgres\n  url: postgresql://nobody@127.0.0.1:1/nope\nexports:\n  - {{ name: orders, table: orders, {mode}, format: parquet, destination: {{ type: stdout }} }}\n"
                ),
            )
            .unwrap();
            let report = dir.path().join("report.json");
            let validate = |depth| {
                run_validate_command(
                    crate::pipeline::TEST_ASSEMBLY,
                    cfg.to_str().unwrap(),
                    Some("orders"),
                    ValidateOutputFormat::Json(Some(report.to_string_lossy().into_owned())),
                    ValidateTarget {
                        depth,
                        ..Default::default()
                    },
                )
            };
            let err = validate(ValidateDepth::Source).expect_err("nothing was read back");
            assert_eq!(
                crate::error::code_of(&err).map(|c| c.id),
                Some(crate::error::codes::VALIDATE_UNVERIFIED.id),
                "{mode}: {err:#}"
            );
            let text = std::fs::read_to_string(&report).unwrap();
            assert!(
                text.contains(
                    "export 'orders': the delivery was not read back against the source: a stdout destination keeps nothing to read back; deliver to a local or cloud destination to have it read back"
                ),
                "{mode}: {text}"
            );
            validate(ValidateDepth::Full).expect("nothing to verify at the other depths");
            validate(ValidateTarget::default().depth).expect("nothing to verify by default");
        }
    }

    /// One finished run of `export` at `uri` with `status`, written into the state beside `cfg`.
    /// The source the config at `cfg` names.
    fn source_of(cfg: &Path) -> crate::config::SourceConfig {
        crate::config::Config::load_with_params(&cfg.to_string_lossy(), None)
            .unwrap()
            .source
    }

    fn record_run(cfg: &Path, export: &str, run_id: &str, uri: &str, status: &str) {
        let s = crate::state::StateStore::open(cfg.to_str().unwrap()).unwrap();
        s.runs()
            .begin_run(run_id, export, uri, "2026-01-01T00:00:00Z")
            .unwrap();
        s.runs()
            .finish_run(run_id, status, "2026-01-01T00:01:00Z")
            .unwrap();
    }

    /// A bare verdict whose export the state records as delivered there becomes a fatal failure that fails the exit gate.
    #[test]
    fn a_bare_verdict_of_a_recorded_delivery_becomes_a_fatal_failure() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = write_cfg(dir.path(), &dir.path().join("out"));
        record_run(&cfg, "orders", "r1", "file:///data/out", "success");
        let mut results = vec![bare_verdict("orders", "file:///data/out", true)];
        settle_recorded_deliveries(cfg.to_str().unwrap(), &source_of(&cfg), &mut results).unwrap();
        let v = &results[0].verification;
        assert!(v.has_failures() && !v.legacy_run && verdict_fails_exit(v));
    }

    /// The state is asked for the due runs where parts are read and no `--prefix` pins the last run.
    #[test]
    fn the_state_is_asked_at_every_depth_that_reads_parts_without_a_pinned_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = write_cfg(dir.path(), &dir.path().join("out"));
        std::fs::write(dir.path().join(".rivet_state.db"), "no database").unwrap();
        let config = Config::load_with_params(cfg.to_str().unwrap(), None).unwrap();
        let asks = |depth, prefix: Option<&str>| {
            let target = ValidateTarget {
                depth,
                prefix_override: prefix.map(str::to_string),
                ..Default::default()
            };
            let ledger = ledger_of(cfg.to_str().unwrap(), &config, &target);
            ledger.at("orders", &config.exports[0].destination).is_err()
        };
        assert!(asks(ValidateDepth::Sample, None) && asks(ValidateDepth::Full, None));
        assert!(!asks(ValidateDepth::Light, None) && !asks(ValidateDepth::Full, Some("p")));
    }

    /// A recorded run whose files are all gone fails with the way out of its mode, and a prefix no run delivered to with a plain run.
    #[test]
    fn a_lost_due_run_is_told_with_the_way_out_of_its_mode() {
        for recorded in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let out = dir.path().join("out");
            std::fs::create_dir_all(&out).unwrap();
            let cfg = write_cfg(dir.path(), &out);
            let yaml = std::fs::read_to_string(&cfg).unwrap();
            let cursor = "mode: incremental\n    cursor_column: id";
            std::fs::write(&cfg, yaml.replace("mode: full", cursor)).unwrap();
            let config = Config::load_with_params(cfg.to_str().unwrap(), None).unwrap();
            let dest = &config.exports[0].destination;
            if recorded {
                record_run(&cfg, "orders", "r1", &dest.uri(), "success");
                let state = crate::state::StateStore::open(cfg.to_str().unwrap()).unwrap();
                let source = config.source.state_key();
                state.runs().record_run_source("r1", &source).unwrap();
                let part = crate::state::DurablePart {
                    run_id: "r1",
                    export_name: "orders",
                    file_name: "p",
                    rows: 1,
                    bytes: 1,
                    format: "parquet",
                    compression: None,
                    mode: "incremental",
                    cursor_high: None,
                    content_fingerprint: "xxh3:1",
                    content_md5: "",
                };
                state.parts().record_durable_part(part).unwrap();
            }
            let (target, mut results) = (ValidateTarget::default(), Vec::new());
            let ledger = ledger_of(cfg.to_str().unwrap(), &config, &target);
            let asked = Asked::new(
                &config,
                "c.yaml",
                &config.exports[0],
                (&target, TEST_WAREHOUSES),
                &ledger,
            );
            verify_export(&asked, &mut results, &mut Vec::new());
            let way = results[0].way_out.as_ref().unwrap();
            assert_eq!(way.is_any_run(), !recorded);
            assert_eq!(results[0].verification.has_failures(), recorded);
        }
    }

    /// A state that does not answer is one finding of an export whose last run is not the whole of it, and none of any other.
    #[test]
    fn an_unanswered_question_is_told_once_and_only_of_a_cursor_export() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = write_cfg(dir.path(), &dir.path().join("out"));
        let full = std::fs::read_to_string(&cfg).unwrap();
        let cursor = full.replace("mode: full", "mode: incremental\n    cursor_column: id");
        for (yaml, want) in [(full, 0), (cursor, 1)] {
            std::fs::write(&cfg, yaml).unwrap();
            let config = Config::load_with_params(cfg.to_str().unwrap(), None).unwrap();
            let (target, ledger) = (ValidateTarget::default(), DueLedger::empty());
            let asked = Asked::new(
                &config,
                "c.yaml",
                &config.exports[0],
                (&target, TEST_WAREHOUSES),
                &ledger,
            );
            let mut told = Vec::new();
            for _ in 0..2 {
                assert!(asked.due(|_| Err("[CODE] no".into()), &mut told).is_empty());
            }
            assert_eq!(told.len(), want, "{told:?}");
        }
    }

    /// A target asked for another day keeps all else it asks.
    #[test]
    fn a_target_on_another_day_changes_its_day_alone() {
        let day = chrono::NaiveDate::from_ymd_opt(2026, 12, 31);
        let asked = ValidateTarget {
            depth: ValidateDepth::Sample,
            ..Default::default()
        };
        let on = asked.on(day.unwrap());
        assert_eq!((on.date, on.depth), (day, ValidateDepth::Sample));
    }

    /// A bare verdict with no recorded success for its export at its prefix stays the legacy pass.
    #[test]
    fn a_bare_verdict_without_a_recorded_success_stays_legacy() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = write_cfg(dir.path(), &dir.path().join("out"));
        record_run(&cfg, "orders", "r1", "file:///data/out", "failed");
        record_run(&cfg, "orders", "r0", "file:///data/other", "interrupted");
        record_run(&cfg, "users", "r2", "file:///data/out", "success");
        record_run(&cfg, "orders", "r3", "file:///data/elsewhere", "success");
        let mut results = vec![bare_verdict("orders", "file:///data/out", true)];
        settle_recorded_deliveries(cfg.to_str().unwrap(), &source_of(&cfg), &mut results).unwrap();
        let v = &results[0].verification;
        assert!(v.is_bare_legacy() && !verdict_fails_exit(v));
    }

    /// A bare verdict whose newest recorded run there did not end becomes a fatal failure naming that run, also when the prefix holds nothing; a failed run needs an object at the prefix.
    #[test]
    fn a_bare_verdict_of_an_unfinished_run_becomes_a_fatal_failure() {
        for (status, part, refused) in [
            ("running", false, true),
            ("interrupted", true, true),
            ("failed", true, true),
            ("failed", false, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let out = dir.path().join("out");
            let cfg = write_cfg(dir.path(), &out);
            if part {
                std::fs::create_dir_all(&out).unwrap();
                std::fs::write(out.join("part-1.parquet"), "x").unwrap();
            }
            let uri = format!("file://{}", out.display());
            record_run(&cfg, "orders", "r1", &uri, status);
            let mut results = vec![bare_verdict("orders", &uri, true)];
            settle_recorded_deliveries(cfg.to_str().unwrap(), &source_of(&cfg), &mut results)
                .unwrap();
            let v = &results[0].verification;
            assert_eq!(verdict_fails_exit(v), refused, "{status} {part}");
            assert_eq!(v.is_bare_legacy(), !refused, "{status} {part}");
            if refused {
                assert!(v.has_verified_wrong_failure());
                assert_eq!(
                    v.failures[0].to_string(),
                    "the run 'r1' of `orders` began at out and did not finish, so the files there \
                     are not a complete export. If that run is still going, wait for it; otherwise \
                     finish the export with `rivet run -c <config> --export orders`, then validate"
                );
            }
        }
    }

    /// A passing manifest beside an open split unit is unfinished until `_SUCCESS` says the export ended.
    #[test]
    fn a_passing_manifest_beside_an_open_split_unit_is_refused_only_without_success() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = write_cfg(dir.path(), &dir.path().join("out"));
        record_run(&cfg, "orders#1", "u1", "file:///data/out", "interrupted");
        for ended in [false, true] {
            let verification = ManifestVerification {
                manifest_found: true,
                legacy_run: false,
                passed: true,
                success_marker_consistent: ended,
                ..ManifestVerification::legacy()
            };
            let mut results = vec![ExportVerdict {
                verification,
                ..bare_verdict("orders", "file:///data/out", true)
            }];
            settle_recorded_deliveries(cfg.to_str().unwrap(), &source_of(&cfg), &mut results)
                .unwrap();
            let v = &results[0].verification;
            assert_eq!(verdict_fails_exit(v), !ended, "_SUCCESS there: {ended}");
        }
    }

    /// A delivered CDC baseline that its consumer removed is not a lost delivery.
    #[test]
    fn a_removed_cdc_baseline_is_not_a_lost_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = write_cfg(dir.path(), &dir.path().join("out"));
        let leg = crate::manifest::snapshot_leg_name("orders", "t");
        record_run(&cfg, &leg, "b1", "file:///data/out", "success");
        let mut results = vec![bare_verdict(&leg, "file:///data/out", true)];
        settle_recorded_deliveries(cfg.to_str().unwrap(), &source_of(&cfg), &mut results).unwrap();
        assert!(results[0].verification.is_bare_legacy());
    }

    /// A prefix a failed run wrote to that cannot be listed is could-not-verify, not a legacy pass.
    #[test]
    fn a_prefix_that_cannot_be_listed_is_not_a_legacy_pass() {
        let mut v = ManifestVerification::legacy();
        v.report_unlisted("denied for postgresql://u:hunter2@h/db".into());
        assert!(!v.is_bare_legacy() && verdict_fails_exit(&v) && !v.has_verified_wrong_failure());
        let said = v.failures[0].to_string();
        assert!(
            said.contains("denied") && !said.contains("hunter2"),
            "{said}"
        );
    }

    /// With no state file the settle step opens nothing, creates nothing and changes no verdict.
    #[test]
    fn settling_without_a_state_file_creates_none_and_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = write_cfg(dir.path(), &dir.path().join("out"));
        let mut results = vec![bare_verdict("orders", "file:///data/out", true)];
        settle_recorded_deliveries(cfg.to_str().unwrap(), &source_of(&cfg), &mut results).unwrap();
        assert!(results[0].verification.is_bare_legacy());
        assert!(!dir.path().join(".rivet_state.db").exists());
    }

    /// An unreadable state is read only for a bare recorded verdict.
    #[test]
    fn an_unreadable_state_is_read_only_for_a_bare_recorded_verdict() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = write_cfg(dir.path(), &dir.path().join("out"));
        std::fs::write(
            dir.path().join(".rivet_state.db"),
            "not a sqlite database ".repeat(60),
        )
        .unwrap();
        let decided = ManifestVerification {
            manifest_found: true,
            legacy_run: false,
            ..ManifestVerification::legacy()
        };
        let mut skipped = vec![
            bare_verdict("orders", "file:///data/out", false),
            ExportVerdict {
                verification: decided,
                ..bare_verdict("orders", "file:///data/out", true)
            },
        ];
        settle_recorded_deliveries(cfg.to_str().unwrap(), &source_of(&cfg), &mut skipped).unwrap();
        let mut read = vec![bare_verdict("orders", "file:///data/out", true)];
        let err = settle_recorded_deliveries(cfg.to_str().unwrap(), &source_of(&cfg), &mut read)
            .unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_FILE_CORRUPT"),
            "{err:#}"
        );
    }

    /// The recorded identity `verify_one_prefix` hands to the settle step.
    #[test]
    fn a_batch_export_and_a_cdc_baseline_carry_a_recorded_identity_unless_a_prefix_is_pinned() {
        let dir = tempfile::tempdir().unwrap();
        let batch = write_cfg(dir.path(), &dir.path().join("out"));
        let cdc = write_single_cdc_cfg(dir.path(), &dir.path().join("cdc-out"));
        let recorded = |cfg: &Path, prefix: Option<&str>| {
            let path = cfg.to_str().unwrap();
            let config = Config::load_with_params(path, None).unwrap();
            let target = ValidateTarget {
                prefix_override: prefix.map(str::to_string),
                ..ValidateTarget::default()
            };
            let (mut results, mut hard) = (Vec::new(), Vec::new());
            let ledger = DueLedger::empty();
            let asked = Asked::new(
                &config,
                path,
                &config.exports[0],
                (&target, TEST_WAREHOUSES),
                &ledger,
            );
            verify_export(&asked, &mut results, &mut hard);
            assert!(hard.is_empty(), "{hard:?}");
            results
                .into_iter()
                .map(|r| r.recorded_as)
                .collect::<Vec<_>>()
        };
        let (name, dest) = recorded(&batch, None)
            .remove(0)
            .expect("a batch export is settled");
        let uri = dest.uri();
        assert!(name == "orders" && uri.starts_with("file://") && uri.ends_with("/out"));
        assert_eq!(recorded(&batch, Some("/elsewhere")).len(), 1);
        assert!(recorded(&batch, Some("/elsewhere"))[0].is_none());
        let cdc = recorded(&cdc, None);
        let legs: Vec<_> = cdc
            .iter()
            .map(|r| r.as_ref().map(|(name, dest)| (name.as_str(), dest.uri())))
            .collect();
        assert!(
            matches!(&legs[..], [Some(("cdc__snapshot_t", at)), None] if at.ends_with("/snapshot")),
            "the baseline is settled, the change log is not: {legs:?}"
        );
    }
}

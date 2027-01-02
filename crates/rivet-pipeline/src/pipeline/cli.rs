//! **Layer: Observability**

use crate::config::Config;
use crate::error::Result;
use crate::error::codes;
use crate::journal::RunEvent;
use crate::pipeline::aggregate;
use crate::pipeline::cdc_tables;
use crate::pipeline::changed_columns;
use crate::pipeline::chunked;
use crate::pipeline::format_bytes;
use crate::pipeline::incarnation;
use crate::pipeline::lost_state;
use crate::pipeline::partition_expand;
use crate::pipeline::planning;
use crate::pipeline::refilled;
use crate::pipeline::renamed;
use crate::scalar::{count_u64, to_f64};
use crate::state::{CommandState, Lent, StateStore};
use anyhow::OrCode as _;

/// Validate the `--config` path BEFORE opening the state store.
fn require_config(config_path: &str) -> Result<Config> {
    Config::load(config_path)
}

/// Who owns a stored export name: a declared export, or the `partition_by` export whose child (`<parent>__<value>`) it is.
pub(super) enum Owner {
    Declared(crate::config::ExportConfig),
    PartitionChild(crate::config::ExportConfig),
}

/// The owner of `name`: an exact declared name first, else the `partition_by` export whose child label (`<parent>__<label>` of any granularity, or `__null`) it carries.
pub(super) fn owner_of(config: &Config, name: &str) -> Option<Owner> {
    if let Ok(found) = crate::config::declared_exports(config, Some(name)) {
        return found.into_iter().next().map(Owner::Declared);
    }
    config
        .exports
        .iter()
        .find(|e| {
            e.partition_by.is_some()
                && name
                    .strip_prefix(e.name.as_str())
                    .and_then(|rest| rest.strip_prefix("__"))
                    .is_some_and(|label| {
                        seeded!(
                            "state-reset-takes-undeclared-name-with-parent-prefix",
                            !label.is_empty(),
                            crate::plan::partition::is_child_label(label)
                        )
                    })
        })
        .cloned()
        .map(Owner::PartitionChild)
}

/// Whether the stored `name` belongs to the declared export `export`.
fn belongs_to(config: &Config, name: &str, export: &str) -> bool {
    seeded!(
        "state-inspect-of-a-partition-shows-nothing",
        false,
        name == export
    ) || match owner_of(config, name) {
        Some(Owner::Declared(e) | Owner::PartitionChild(e)) => e.name == export,
        None => false,
    }
}

/// Bail if `export_name` is neither declared in `config` nor a partition child of a declared export, listing the known names.
pub(super) fn require_known_export(
    config: &Config,
    config_path: &str,
    export_name: &str,
) -> Result<()> {
    if owner_of(config, export_name).is_some() {
        return Ok(());
    }
    let known: Vec<&str> = config.exports.iter().map(|e| e.name.as_str()).collect();
    crate::rivet_bail!(
        crate::error::codes::CLI_EXPORT_UNKNOWN,
        "export '{}' is not defined in '{}'.\n  Known exports: {}",
        export_name,
        config_path,
        if known.is_empty() {
            "(none defined)".to_string()
        } else {
            known.join(", ")
        },
    );
}

/// Open the state store for a command scoped to `export_name`.
fn open_for_export<'c>(
    config: &Config,
    command: &'c CommandState,
    export_name: Option<&str>,
) -> Result<Lent<'c>> {
    let config_path = command.config_path();
    let Some(name) = export_name else {
        return command.store();
    };
    require_known_export(config, config_path, name)?;
    let state = command.store()?;
    if let Some(Owner::PartitionChild(parent)) = owner_of(config, name)
        && seeded!(
            "state-inspect-accepts-a-label-the-state-does-not-hold",
            false,
            !state.cursors().holds_export(name)?
        )
    {
        crate::rivet_bail!(
            crate::error::codes::CLI_EXPORT_UNKNOWN,
            "export '{}' is a partition of '{}' but the state holds nothing for it.\n  Hint: `rivet state show -c {}` lists what is tracked.",
            name,
            parent.name,
            config_path,
        );
    }
    Ok(state)
}

/// Union a per-export scoped query across the config's DECLARED exports, newest `limit` across them.
fn scoped_union<T>(
    config: &Config,
    limit: usize,
    fetch: impl Fn(&str) -> Result<Vec<T>>,
    key: impl Fn(&T) -> &str,
) -> Result<Vec<T>> {
    let mut all = Vec::new();
    for e in &config.exports {
        all.extend(fetch(&e.name)?);
    }
    all.sort_by(|a, b| key(b).cmp(key(a)));
    all.truncate(limit);
    Ok(all)
}

/// Keep only rows whose export is declared in `config` or is a partition child of a declared export.
fn retain_declared<T>(rows: Vec<T>, config: &Config, name_of: impl Fn(&T) -> &str) -> Vec<T> {
    rows.into_iter()
        .filter(|r| owner_of(config, name_of(r)).is_some())
        .collect()
}

/// Metrics scoped to the config's exports (an explicit, already-validated `-e` passes through).
fn scoped_metrics(
    state: &StateStore,
    config: &Config,
    export_name: Option<&str>,
    limit: usize,
) -> Result<Vec<crate::state::ExportMetric>> {
    match export_name {
        Some(name) => state
            .metrics()
            .get_metrics(Some(crate::state::RunScope::new(name, "")), limit),
        None => scoped_union(
            config,
            limit,
            |n| {
                state
                    .metrics()
                    .get_metrics(Some(crate::state::RunScope::new(n, "")), limit)
            },
            |m| &m.run_at,
        ),
    }
}

/// A `--last 0` asks for ZERO rows — an empty result is then a zero-row request, NOT an empty ledger, so the "no <X> recorded yet" text is suppressed (the --json path already returns []).
fn is_zero_row_request(limit: usize) -> bool {
    limit == 0
}

pub fn show_state(command: &CommandState, json: bool) -> Result<()> {
    let config_path = command.config_path();
    let config = require_config(config_path)?;
    let state = command.store()?;
    let states = retain_declared(state.cursors().list_all()?, &config, |s| &s.export_name);
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&states).or_code(&codes::INTERNAL_RUN_INVARIANT)?
        );
        return Ok(());
    }
    if states.is_empty() {
        let any_run = config.exports.iter().any(|e| {
            state
                .metrics()
                .get_metrics(Some(crate::state::RunScope::new(&e.name, "")), 1)
                .map(|m| !m.is_empty())
                .unwrap_or(false)
        });
        if any_run {
            println!(
                "No incremental cursor recorded yet.\n  \
                 This command shows incremental-mode cursors only.\n  \
                 For chunked / full runs, see:\n  \
                 • rivet metrics      — per-run history (status, rows, duration)\n  \
                 • rivet state files  — every produced file with row count + size"
            );
        } else {
            println!("{}", never_run_hint(config_path));
        }
        return Ok(());
    }
    println!("{:<30} {:<40} LAST RUN", "EXPORT", "LAST CURSOR");
    println!("{}", "-".repeat(90));
    for s in &states {
        println!(
            "{:<30} {:<40} {}",
            crate::redact::one_line(&s.export_name),
            crate::redact::one_line(s.last_cursor_value.as_deref().unwrap_or("-")),
            s.last_run_at.as_deref().unwrap_or("-"),
        );
    }
    Ok(())
}

/// Epic G / ADR-0008 — explicit committed / verified boundaries per export.
pub fn show_progression(command: &CommandState, export_name: Option<&str>) -> Result<()> {
    let config_path = command.config_path();
    let config = require_config(config_path)?;
    let state = open_for_export(&config, command, export_name)?;
    let entries = select_progression(
        &config,
        state
            .progression()
            .list_progression(&config.source.state_key())?,
        export_name,
    );
    let has_any = entries
        .iter()
        .any(|p| p.committed.is_some() || p.verified.is_some());
    if !has_any {
        println!("No progression boundaries recorded yet.");
        return Ok(());
    }

    println!(
        "{:<30} {:<12} {:<30} {:<25} {:<12} {:<30}",
        "EXPORT", "COMM MODE", "COMMITTED", "COMMITTED AT", "VERI MODE", "VERIFIED"
    );
    println!("{}", "-".repeat(145));
    for p in &entries {
        let (c_mode, c_val, c_at) = match &p.committed {
            Some(b) => (
                b.strategy.as_str().to_string(),
                boundary_value(b),
                b.at.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
            ),
            None => ("-".into(), "-".into(), "-".into()),
        };
        let (v_mode, v_val) = match &p.verified {
            Some(b) => (b.strategy.as_str().to_string(), boundary_value(b)),
            None => ("-".into(), "-".into()),
        };
        println!(
            "{:<30} {:<12} {:<30} {:<25} {:<12} {:<30}",
            crate::redact::one_line(&p.export_name),
            c_mode,
            crate::redact::one_line(&c_val),
            c_at,
            v_mode,
            crate::redact::one_line(&v_val)
        );
    }
    Ok(())
}

/// The boundaries `rivet state progression` shows.
fn select_progression(
    config: &Config,
    rows: Vec<crate::state::ExportProgression>,
    export: Option<&str>,
) -> Vec<crate::state::ExportProgression> {
    match export {
        Some(name) => rows
            .into_iter()
            .filter(|p| belongs_to(config, &p.export_name, name))
            .collect(),
        None => retain_declared(rows, config, |p| &p.export_name),
    }
}

fn boundary_value(b: &crate::state::Boundary) -> String {
    if let Some(c) = &b.cursor {
        c.clone()
    } else if let Some(idx) = b.chunk_index {
        format!("chunk #{idx}")
    } else {
        "-".into()
    }
}

/// How many partitions `state reset` holds the run lease of at once.
const RESET_LEASES: usize = 16;

/// `rivet state reset`: return a declared export, with every partition child it holds, or one stored partition child to a "never ran" state.
pub fn reset_state(command: &CommandState, export_name: &str) -> Result<()> {
    let config_path = command.config_path();
    let config = crate::config::Config::load(config_path)?;
    let Some(owner) = owner_of(&config, export_name) else {
        let known: Vec<String> = config.exports.iter().map(|e| e.name.clone()).collect();
        crate::rivet_bail!(
            crate::error::codes::CLI_EXPORT_UNKNOWN,
            "export '{}' not found in config '{}'.\n  Known exports: {}\n  Hint: check the spelling, or run `rivet state show -c {}` to see what is currently tracked.",
            export_name,
            config_path,
            if known.is_empty() {
                "(none defined)".to_string()
            } else {
                known.join(", ")
            },
            config_path,
        );
    };
    let source = config.source.try_state_key().map_err(|e| {
        crate::error::recoded(
            &e,
            crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
            format!(
                "export '{export_name}': `state reset` clears the progress this config's source \
             holds and no other source's, and the source did not resolve — nothing was \
             reset.\n  {e:#}"
            ),
        )
    })?;
    let state = command.store()?;
    let stored = state.cursors().stored_export_names(&source)?;
    let mut family = vec![export_name.to_string()];
    match owner {
        Owner::Declared(_) => family.extend(
            stored
                .iter()
                .filter(|n| n.as_str() != export_name && belongs_to(&config, n, export_name))
                .filter(|_| seeded!("state-reset-skips-partition-children", false, true))
                .cloned(),
        ),
        Owner::PartitionChild(parent) if !stored.iter().any(|n| n == export_name) => {
            let children: Vec<&String> = stored
                .iter()
                .filter(|n| {
                    seeded!(
                        "state-reset-lists-the-parent-as-a-partition",
                        false,
                        n.as_str() != parent.name
                    ) && belongs_to(&config, n, &parent.name)
                })
                .collect();
            crate::rivet_bail!(
                crate::error::codes::CLI_EXPORT_UNKNOWN,
                "export '{}' is a partition of '{}' but holds no progress on this source.\n  Partitions held: {}\n  Hint: `rivet state reset -c {} --export {}` starts every partition over.",
                export_name,
                parent.name,
                if children.is_empty() {
                    "(none)".to_string()
                } else {
                    children
                        .iter()
                        .map(|n| n.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                },
                config_path,
                parent.name,
            );
        }
        Owner::PartitionChild(_) => {}
    }
    reset_family(&state, &source, &family, config_path, || {})?;
    println!("{}", reset_report(&family));
    Ok(())
}

/// Reset `family` (the export first, then its partition children) under their run leases.
fn reset_family(
    state: &StateStore,
    source: &str,
    family: &[String],
    config_path: &str,
    between: impl FnOnce(),
) -> Result<()> {
    let claim = |n: &String, done: Option<&str>| {
        chunked::claim_export_progress_saying(state, n, source, "reset its state", done)
    };
    let Some((export, children)) = family.split_first() else {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            "a state reset names no export"
        );
    };
    let _export_lease = if seeded!("reset-under-a-live-run", false, true) {
        Some(claim(export, None)?)
    } else {
        None
    };
    if seeded!("reset-under-a-live-run", false, true) {
        children.iter().try_for_each(|n| claim(n, None).map(drop))?;
    }
    between();
    let mut cleared = 0;
    for batch in children.chunks(seeded!(
        "state-reset-holds-every-lease-at-once",
        children.len().max(1),
        RESET_LEASES
    )) {
        let done = (cleared > 0).then(|| {
            format!(
                "{cleared} of {} partition(s) were already reset and '{export}' kept its state, so the reset is half done; `rivet state reset -c {config_path} --export {export}` finishes it once the run ends",
                children.len()
            )
        });
        let _held = if seeded!("reset-under-a-live-run", false, true) {
            batch
                .iter()
                .map(|n| claim(n, done.as_deref()))
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };
        state.cursors().reset_all(batch, source)?;
        cleared += batch.len();
    }
    crate::test_hook::maybe_panic_at("state_reset_after_partitions");
    state.cursors().reset(export, source)
}

/// What `state reset` prints: the export it reset (first in `family`) and, when it holds any, the partition children cleared with it.
fn reset_report(family: &[String]) -> String {
    let Some((export, children)) = family.split_first() else {
        return "Nothing to reset".to_string();
    };
    let mut report = format!("State reset for export '{export}'");
    if !children.is_empty() {
        report.push_str(&format!(
            "\n  and its {} partition(s): {}",
            children.len(),
            children.join(", ")
        ));
    }
    report
}

/// The context of the journal event `rivet state accept` records, and the status of its journal.
const ACCEPTED: &str = "accepted";

/// What `journal` says `rivet state accept` kept, when it is the journal of an acceptance.
fn acceptance(journal: &crate::journal::RunJournal) -> Option<&str> {
    journal.warnings().into_iter().find_map(|e| match &e.event {
        RunEvent::Warning { context, message } if context == ACCEPTED => Some(message.as_str()),
        RunEvent::PlanResolved(_)
        | RunEvent::PlanWarning { .. }
        | RunEvent::FileWritten { .. }
        | RunEvent::ChunkStarted { .. }
        | RunEvent::ChunkCompleted { .. }
        | RunEvent::ChunkFailed { .. }
        | RunEvent::RetryAttempted { .. }
        | RunEvent::QualityIssue { .. }
        | RunEvent::SchemaChanged { .. }
        | RunEvent::Warning { .. }
        | RunEvent::ParallelismAdjusted { .. }
        | RunEvent::ValidationResult { .. }
        | RunEvent::ReconciliationResult { .. }
        | RunEvent::RunCompleted { .. } => None,
    })
}

/// `rivet state accept`: keep the stored progress of one export under the stream it reads now, and journal that the operator said so.
pub fn accept_state(
    assembly: crate::pipeline::Assembly,
    command: &CommandState,
    export_name: &str,
    params: Option<&std::collections::BTreeMap<String, String>>,
) -> Result<()> {
    let config_path = command.config_path();
    let engines = assembly.engines;
    let config = Config::load_with_params(config_path, params)?;
    require_known_export(&config, config_path, export_name)?;
    let partitioned = match owner_of(&config, export_name) {
        Some(Owner::PartitionChild(e)) => Some(e),
        Some(Owner::Declared(e)) if e.partition_by.is_some() => Some(e),
        _ => None,
    };
    if let Some(parent) = partitioned.filter(|e| e.mode != crate::config::ExportMode::Full) {
        if move_partitions(engines, &config, &parent, export_name, command, params)? > 0 {
            return Ok(());
        }
        crate::rivet_bail!(
            crate::error::codes::STATE_ACCEPT_PARTITIONED,
            "export '{export_name}': `state accept` keeps the progress of one export, and the progress of '{}' is held per partition, so nothing was changed.\n  Hint: `rivet state reset -c {config_path} --export {}` starts every partition over with a full pass.",
            parent.name,
            parent.name,
        );
    }
    let export = &crate::pipeline::run_set::RunSet::one(&config, export_name)?;
    if export.mode == crate::config::ExportMode::Cdc {
        return accept_captured_tables(assembly, &config, export, command);
    }
    let source = source_to_accept_on(&config, export_name)?;
    let config_dir = std::path::Path::new(config_path).parent();
    let config_dir = config_dir.unwrap_or_else(|| std::path::Path::new("."));
    let plan = planning::build_plan_coded(engines, &config, export, config_dir, params)?;
    let state = command.store()?;
    let _held =
        chunked::claim_export_progress(&state, export_name, &source, "accept its edited query")?;
    let bound = incarnation::bound_to_source(engines, &plan)?;
    let plan = bound.unwrap_or(plan);
    let key = plan.progress_key();
    if let Some(message) = renamed::accept_renamed(&config, &state, &key)? {
        return journal_acceptance(&state, export_name, message);
    }
    if let Some(message) =
        lost_state::accept_from_the_manifest(&state, &plan, &key, config.load.is_some())?
    {
        return journal_acceptance(&state, export_name, message);
    }
    let from = state.progress().source_to_move_from(&key)?;
    let _held_elsewhere = from
        .filter(|_| seeded!("accept-moves-a-live-run", false, true))
        .map(|from| chunked::claim_export_progress(&state, export_name, &from, "move its progress"))
        .transpose()?;
    let kept = match state.progress().accept(&key)? {
        crate::state::Accepted::NoProgress => {
            println!(
                "Export '{export_name}' holds no stored progress on this source that a run would continue from; nothing to accept."
            );
            None
        }
        crate::state::Accepted::Unchanged => {
            let moved = accept_table_as_it_is(&state, &plan, &key, engines)?;
            if moved.is_none() {
                println!(
                    "The stored progress of export '{export_name}' already belongs to what it reads now; nothing changed."
                );
            }
            moved
        }
        crate::state::Accepted::Rebound {
            held,
            was,
            now,
            recreated,
        } => {
            let kept = format!(
                "stored progress ({held}) written reading `{was}` is kept for `{now}` by `rivet state accept`"
            );
            journal_acceptance(&state, export_name, kept)?;
            if !recreated {
                return Ok(());
            }
            accept_table_as_it_is(&state, &plan, &key, engines)?
        }
        crate::state::Accepted::Rekeyed { held, from } => Some(moved_onto(&held, &from, &source)),
    };
    match kept {
        Some(message) => journal_acceptance(&state, export_name, message),
        None => Ok(()),
    }
}

/// Take the columns and the newest row of the table `plan` reads as they are now: what was kept, `None` when both are the ones on record.
fn accept_table_as_it_is(
    state: &StateStore,
    plan: &crate::plan::ResolvedRunPlan,
    key: &crate::state::ProgressKey,
    engines: crate::source::engine_interface::Engines,
) -> Result<Option<String>> {
    let columns = changed_columns::accept(plan, state, engines)?;
    let newest = refilled::accept_the_newest_row(state, plan, key, engines)?;
    Ok(columns
        .into_iter()
        .chain(newest)
        .reduce(|a, b| format!("{a}; {b}")))
}

/// The source key `rivet state accept` re-binds progress to, refused when the config's source does not resolve.
fn source_to_accept_on(config: &Config, export_name: &str) -> Result<String> {
    config.source.try_state_key().map_err(|e| {
        crate::error::recoded(
            &e,
            crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
            format!(
                "export '{export_name}': `state accept` re-binds the progress this config's source \
             holds and no other source's, and the source did not resolve — nothing was \
             changed.\n  {e:#}"
            ),
        )
    })
}

/// Move onto the config's source the progress that the partitions of `parent` (or the one named `export_name`) hold on another spelling of it; how many were moved.
fn move_partitions(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    parent: &crate::config::ExportConfig,
    export_name: &str,
    command: &CommandState,
    params: Option<&std::collections::BTreeMap<String, String>>,
) -> Result<usize> {
    let config_path = command.config_path();
    let state = command.store()?;
    let source = source_to_accept_on(config, export_name)?;
    let config_dir = std::path::Path::new(config_path).parent();
    let config_dir = config_dir.unwrap_or_else(|| std::path::Path::new("."));
    let held = state.cursors().export_names_held_elsewhere(&source)?;
    let asked = |name: &&String| export_name == parent.name || name.as_str() == export_name;
    let children = held
        .iter()
        .filter(asked)
        .filter(|name| belongs_to(config, name, &parent.name))
        .filter_map(|name| partition_expand::child_named(parent, name));
    let mut moved = 0;
    for child in children {
        let plan = planning::build_plan_coded(engines, config, &child, config_dir, params)?;
        let key = plan.progress_key();
        let Some(from) = state.progress().source_to_move_from(&key)? else {
            continue;
        };
        let done = (moved > 0).then(|| {
            format!("The progress of {moved} partition(s) of '{}' was already moved; this command moves the rest once the run ends.", parent.name)
        });
        let claim = |source: &str| {
            let what = "move its progress";
            chunked::claim_export_progress_saying(
                &state,
                &child.name,
                source,
                what,
                done.as_deref(),
            )
        };
        let _held = (claim(&source)?, claim(&from)?);
        if let crate::state::Accepted::Rekeyed { held, from } = state.progress().accept(&key)? {
            journal_acceptance(&state, &child.name, moved_onto(&held, &from, &source))?;
            moved += 1;
        }
    }
    Ok(moved)
}

/// What the journal says of progress `held` that `rivet state accept` moved between two sources.
fn moved_onto(held: &str, from: &str, source: &str) -> String {
    format!(
        "stored progress ({held}) held on source `{}` is moved onto source `{source}` by `rivet state accept`",
        crate::state::shown_source(from)
    )
}

/// Keep a CDC stream whose captured name now stands for another table; its log position is not touched.
fn accept_captured_tables(
    assembly: crate::pipeline::Assembly,
    config: &Config,
    export: &crate::config::ExportConfig,
    command: &CommandState,
) -> Result<()> {
    let config_path = command.config_path();
    let engines = assembly.engines;
    let state = command.store()?;
    let source = config.source.state_key();
    let what = "accept its replaced table or changed columns";
    let _held = chunked::claim_export_progress(&state, &export.name, &source, what)?;
    let (was, tables) =
        cdc_tables::CapturedNumbers::read(engines, config, export, &state, None, &[])?;
    let replaced = tables.accept(engines, &was, config, export, &state, config_path)?;
    let added = crate::pipeline::cdc_added::accept(
        crate::pipeline::cdc_admission::Stream::alone(assembly, config, export, config_path),
        &state,
    )?;
    let kept: Vec<String> = replaced.into_iter().chain(added).collect();
    match (!kept.is_empty()).then(|| kept.join("; ")) {
        Some(message) => journal_acceptance(&state, &export.name, message),
        None => {
            println!(
                "Export '{}' is a cdc export: it stores a log position, not a cursor, and its tables and their columns are the ones it read before, so `state accept` has nothing to keep for it; nothing changed.",
                export.name
            );
            Ok(())
        }
    }
}

/// Journal what `rivet state accept` kept for `export_name` and print it.
fn journal_acceptance(state: &StateStore, export_name: &str, message: String) -> Result<()> {
    let at = chrono::Utc::now().format("%Y%m%dT%H%M%S%.3f");
    let mut journal =
        crate::journal::RunJournal::new(format!("{export_name}_accept_{at}"), export_name);
    journal.record(RunEvent::Warning {
        context: ACCEPTED.into(),
        message: message.clone(),
    });
    journal.record(RunEvent::RunCompleted {
        status: ACCEPTED.into(),
        error_message: None,
        duration_ms: 0,
    });
    state.journals().store_journal(&journal)?;
    println!(
        "Accepted for export '{export_name}': {message}. The next run continues from it; `rivet journal -c <config> --export {export_name}` shows this acceptance."
    );
    Ok(())
}

pub fn show_files(
    command: &CommandState,
    export_name: Option<&str>,
    limit: usize,
    json: bool,
) -> Result<()> {
    let config_path = command.config_path();
    let config = require_config(config_path)?;
    let state = open_for_export(&config, command, export_name)?;
    let files = match export_name {
        Some(name) => state.parts().get_files(Some(name), limit)?,
        None => scoped_union(
            &config,
            limit,
            |n| state.parts().get_files(Some(n), limit),
            |f| &f.created_at,
        )?,
    };
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&files).or_code(&codes::INTERNAL_RUN_INVARIANT)?
        );
        return Ok(());
    }
    if files.is_empty() {
        if !is_zero_row_request(limit) {
            println!("No files recorded yet.");
        }
        return Ok(());
    }
    println!("{}", files_header());
    println!("{}", "-".repeat(115));
    for f in &files {
        println!(
            "{}",
            files_row(
                &f.run_id,
                &f.file_name,
                f.row_count,
                &format_bytes(count_u64(f.bytes)),
                &f.created_at,
            )
        );
    }
    Ok(())
}

/// The BYTES column: a run that wrote nothing shows a dash.
fn bytes_cell(written: i64) -> String {
    if written > 0 {
        format_bytes(count_u64(written))
    } else {
        "-".into()
    }
}

pub fn show_metrics(
    command: &CommandState,
    export_name: Option<&str>,
    limit: usize,
    json: bool,
) -> Result<()> {
    let config_path = command.config_path();
    let config = require_config(config_path)?;
    let state = open_for_export(&config, command, export_name)?;
    let metrics = scoped_metrics(&state, &config, export_name, limit)?;
    if json {
        println!("{}", aggregate::metrics_to_json(&metrics)?);
        return Ok(());
    }
    if metrics.is_empty() {
        if !is_zero_row_request(limit) {
            println!("No metrics recorded yet.");
        }
        return Ok(());
    }
    println!(
        "{:<20} {:<10} {:>10} {:>10} {:>8} {:>6} {:>10} RUN ID",
        "EXPORT", "STATUS", "ROWS", "DURATION", "RSS", "FILES", "BYTES"
    );
    println!("{}", "-".repeat(110));
    for m in &metrics {
        let duration = if m.duration_ms >= 1000 {
            format!("{:.1}s", to_f64(m.duration_ms) / 1000.0)
        } else {
            format!("{}ms", m.duration_ms)
        };
        let rss = m
            .peak_rss_mb
            .map(|r| format!("{}MB", r))
            .unwrap_or_else(|| "-".into());
        let bytes = bytes_cell(m.bytes_written);
        let run_id = m.run_id.as_deref().unwrap_or(&m.run_at);
        println!(
            "{:<20} {:<10} {:>10} {:>10} {:>8} {:>6} {:>10} {}",
            crate::redact::one_line(&m.export_name),
            m.status,
            m.total_rows,
            duration,
            rss,
            m.files_produced,
            bytes,
            crate::redact::one_line(run_id)
        );
        if let Some(err) = &m.error_message {
            println!("  Error: {}", err);
        }
        let mut flags = Vec::new();
        if m.retries > 0 {
            flags.push(format!("retries={}", m.retries));
        }
        if let Some(v) = m.validated {
            flags.push(format!("validated={}", if v { "pass" } else { "FAIL" }));
        }
        if let Some(sc) = m.schema_changed {
            flags.push(format!("schema={}", if sc { "CHANGED" } else { "ok" }));
        }
        if !flags.is_empty() {
            println!("  {}", flags.join("  "));
        }
    }
    Ok(())
}

/// Whether `name` is a declared export, or a name rivet synthesizes from one.
fn export_is_declared(config: &Config, name: &str) -> bool {
    let leg_parent = crate::manifest::snapshot_family(name);
    let unit_giant = crate::state::split_giant(name);
    config
        .exports
        .iter()
        .any(|e| e.name == name || e.name == leg_parent || unit_giant == Some(e.name.as_str()))
        || matches!(owner_of(config, name), Some(Owner::PartitionChild(_)))
}

pub fn reset_chunk_checkpoint(command: &CommandState, export_name: &str) -> Result<()> {
    let config_path = command.config_path();
    let config = require_config(config_path)?;
    if !export_is_declared(&config, export_name) {
        let known: Vec<String> = config.exports.iter().map(|e| e.name.clone()).collect();
        crate::rivet_bail!(
            crate::error::codes::CLI_EXPORT_UNKNOWN,
            "export '{}' not found in config '{}'.\n  Known exports: {}\n  Hint: check the spelling, or run `rivet state chunks -c {} -e <name>` to inspect a checkpoint.",
            export_name,
            config_path,
            if known.is_empty() {
                "(none defined)".to_string()
            } else {
                known.join(", ")
            },
            config_path,
        );
    }
    let source = reset_chunks_source(&config, &format!("export '{export_name}'"))?;
    let state = command.store()?;
    let _held = if seeded!("reset-under-a-live-run", false, true) {
        Some(chunked::claim_export_progress(
            &state,
            export_name,
            &source,
            "remove its chunk checkpoint",
        )?)
    } else {
        None
    };
    remove_chunk_checkpoint(&state, export_name, &source)
}

/// Remove the chunk checkpoint of `export` on `source` and the boundary its chunks committed.
fn remove_chunk_checkpoint(state: &StateStore, export: &str, source: &str) -> Result<()> {
    let n = state.chunk_runs().reset_chunk_checkpoint(export, source)?;
    state.progression().delete_progression(export, source)?;
    println!("Removed {n} chunk run record(s) for export '{export}'.");
    Ok(())
}

/// Close the run `run_id` for `rivet state finish-run`, refused while a live process holds the lease of its export.
pub fn finish_run(command: &CommandState, run_id: &str) -> Result<crate::state::FinishOutcome> {
    let state = command.store()?;
    let what = format!("close run '{run_id}'");
    let running = state.runs().run_status_of(run_id)?.as_deref() == Some("running");
    let _held = match state.runs().scope_of_run(run_id)? {
        Some((export, source))
            if running && seeded!("finish-run-closes-a-live-run", false, true) =>
        {
            Some(chunked::claim_export_progress(
                &state, &export, &source, &what,
            )?)
        }
        _ => None,
    };
    state
        .runs()
        .finish_run_checked(run_id, &chrono::Utc::now().to_rfc3339())
}

/// The source `state reset-chunks` removes checkpoints of, or the refusal when `config`'s source does not resolve.
fn reset_chunks_source(config: &Config, scope: &str) -> Result<String> {
    if seeded!("reset-chunks-by-export-name", true, false) {
        return Ok(config.source.state_key());
    }
    config.source.try_state_key().map_err(|e| {
        crate::error::recoded(
            &e,
            crate::error::codes::CONFIG_SOURCE_CONNECTION_INVALID,
            format!("{scope}: `state reset-chunks` removes the chunk checkpoints this config's source holds and no other source's, and the source did not resolve — nothing was removed.\n  {e:#}"),
        )
    })
}

/// Clear chunk checkpoints for every export **named in `config_path`'s YAML** that currently has an `in_progress` chunk run (`chunk_run.status = 'in_progress'`).
pub fn reset_chunk_checkpoints_stuck(command: &CommandState) -> Result<()> {
    let config_path = command.config_path();
    let cfg = Config::load(config_path)?;
    let source = reset_chunks_source(&cfg, "--stuck-checkpoints")?;
    let state = command.store()?;
    let stuck = state
        .chunk_runs()
        .list_export_names_with_in_progress_chunk_runs(&source)?;
    if stuck.is_empty() {
        println!("No exports have an in-progress chunk checkpoint run for this config's source.");
        println!(
            "(Nothing with chunk_run.status = 'in_progress' under `{source}` in {}.)",
            StateStore::state_db_path(config_path).display()
        );
        return Ok(());
    }

    let mut skipped_not_in_config = Vec::new();
    let mut targets = Vec::new();
    for name in stuck {
        if export_is_declared(&cfg, &name) {
            targets.push(name);
        } else {
            skipped_not_in_config.push(name);
        }
    }

    for name in &skipped_not_in_config {
        println!(
            "Skipping '{}' — chunk checkpoint still in_progress but this export is not in the config.",
            name
        );
    }

    if targets.is_empty() {
        println!(
            "No matching exports to reset (none of the in-progress runs belong to exports in this config)."
        );
        return Ok(());
    }

    println!(
        "Resetting chunk checkpoints for {} export(s) with in_progress runs: {}",
        targets.len(),
        targets.join(", ")
    );

    for name in targets {
        let _held = if seeded!("reset-under-a-live-run", true, false) {
            None
        } else {
            let Some(held) = chunked::try_run_lease(&state, &name, &source)? else {
                println!(
                    "Skipping '{}': {} is in progress in a live rivet process, so its checkpoint is not stuck.",
                    name,
                    chunked::live_run_label(&state, &name, &source)?
                );
                continue;
            };
            Some(held)
        };
        remove_chunk_checkpoint(&state, &name, &source)?;
    }
    Ok(())
}

pub fn show_chunk_checkpoint(command: &CommandState, export_name: &str, json: bool) -> Result<()> {
    let config_path = command.config_path();
    let config = require_config(config_path)?;
    let state = open_for_export(&config, command, Some(export_name))?;
    let source = config.source.state_key();
    let scope = crate::state::RunScope::new(export_name, &source);
    if json {
        let report = match state.chunk_runs().get_latest_chunk_run(scope)? {
            None => serde_json::Value::Null,
            Some((run_id, plan_hash, status, updated_at)) => {
                let tasks: Vec<serde_json::Value> = state
                    .chunk_tasks()
                    .list_chunk_tasks_for_run(&run_id)?
                    .iter()
                    .map(|t| {
                        serde_json::json!({
                            "chunk_index": t.chunk_index,
                            "status": t.status,
                            "start_key": t.start_key,
                            "end_key": t.end_key,
                            "attempts": t.attempts,
                            "rows_written": t.rows_written,
                            "file_name": t.file_name,
                            "last_error": t.last_error,
                        })
                    })
                    .collect();
                serde_json::json!({
                    "export": export_name,
                    "run_id": run_id,
                    "plan_hash": plan_hash,
                    "status": status,
                    "updated_at": updated_at,
                    "tasks": tasks,
                })
            }
        };
        println!(
            "{}",
            serde_json::to_string_pretty(&report).or_code(&codes::INTERNAL_RUN_INVARIANT)?
        );
        return Ok(());
    }
    println!(
        "database:   {}",
        StateStore::state_db_path(config_path).display()
    );
    let Some((run_id, plan_hash, status, updated_at)) =
        state.chunk_runs().get_latest_chunk_run(scope)?
    else {
        println!("No chunk checkpoint data for export '{}'.", export_name);
        return Ok(());
    };
    println!("export:     {}", crate::redact::one_line(export_name));
    println!("run_id:     {}", crate::redact::one_line(&run_id));
    println!("plan_hash:  {}", plan_hash);
    println!("status:     {}", status);
    println!("updated_at: {}", updated_at);
    println!();
    println!(
        "{:<6} {:<12} {:<18} {:<18} {:>4} {:>8} FILE",
        "IDX", "STATUS", "START", "END", "ATT", "ROWS"
    );
    println!("{}", "-".repeat(90));
    for t in state.chunk_tasks().list_chunk_tasks_for_run(&run_id)? {
        let file = t.file_name.as_deref().unwrap_or("-");
        let rows = t
            .rows_written
            .map(|r| r.to_string())
            .unwrap_or_else(|| "-".into());
        println!(
            "{:<6} {:<12} {:<18} {:<18} {:>4} {:>8} {}",
            t.chunk_index, t.status, t.start_key, t.end_key, t.attempts, rows, file
        );
        if let Some(e) = &t.last_error {
            println!("       error: {}", e);
        }
    }
    Ok(())
}

/// Display recent run journal entries for an export.
pub fn show_journal(
    command: &CommandState,
    export_name: &str,
    limit: usize,
    run_id: Option<&str>,
) -> Result<()> {
    let config_path = command.config_path();
    let config = require_config(config_path)?;
    let state = open_for_export(&config, command, Some(export_name))?;

    let journals = if let Some(rid) = run_id {
        match state.journals().load_journal(rid)? {
            Some(j) if j.export_name != export_name => crate::rivet_bail!(
                crate::error::codes::CLI_RUN_ID_EXPORT_MISMATCH,
                "run_id '{}' belongs to export '{}', not '{}' (the -e/--export you passed). \
                 Pass the matching -e, or omit --run-id to list '{}'s recent runs.",
                rid,
                j.export_name,
                export_name,
                export_name
            ),
            Some(j) => vec![j],
            None => {
                println!("No journal found for run_id '{rid}'.");
                return Ok(());
            }
        }
    } else {
        state.journals().recent_journals(export_name, limit)?
    };

    if journals.is_empty() {
        if !is_zero_row_request(limit) {
            println!("No journal entries for export '{export_name}' yet.");
            println!("Journals are recorded after each `rivet run`.");
        }
        return Ok(());
    }

    for journal in &journals {
        let outcome = journal.final_outcome().and_then(|e| {
            if let RunEvent::RunCompleted {
                status,
                duration_ms,
                ..
            } = &e.event
            {
                Some((status.as_str(), *duration_ms))
            } else {
                None
            }
        });
        let (status_str, duration_str) = match outcome {
            Some((s, ms)) if ms >= 1000 => (s, format!("{:.1}s", to_f64(ms) / 1000.0)),
            Some((s, ms)) => (s, format!("{ms}ms")),
            None => ("(incomplete)", String::new()),
        };
        let icon = match status_str {
            "success" => "✓",
            "failed" => "✗",
            _ => "•",
        };
        println!(
            "\n{icon} {export}  {status}  {dur}",
            export = crate::redact::one_line(&journal.export_name),
            status = status_str,
            dur = duration_str,
        );
        println!("  run_id: {}", crate::redact::one_line(&journal.run_id));
        if let Some(message) = acceptance(journal) {
            println!("  accepted: {message}");
        }

        print!("{}", files_text(journal));

        print_findings(journal);
    }
    println!();
    Ok(())
}

/// How much a run wrote and one line for each file; empty when it wrote none.
fn files_text(journal: &crate::journal::RunJournal) -> String {
    let files = journal.files();
    let (mut total_rows, mut total_bytes, mut lines) = (0, 0, String::new());
    for e in &files {
        if let RunEvent::FileWritten {
            file_name,
            rows,
            bytes,
            ..
        } = &e.event
        {
            total_rows += rows;
            total_bytes += bytes;
            lines.push_str(&format!(
                "    - {}  ({} rows, {})\n",
                crate::redact::one_line(file_name),
                rows,
                format_bytes(*bytes),
            ));
        }
    }
    if files.is_empty() {
        return lines;
    }
    format!(
        "  files:  {}  rows: {}  size: {}\n{lines}",
        files.len(),
        total_rows,
        format_bytes(total_bytes),
    )
}

/// Print the retries, quality issues, schema changes and error of a run.
fn print_findings(journal: &crate::journal::RunJournal) {
    let retries = journal.retries();
    if !retries.is_empty() {
        println!("  retries: {}", retries.len());
    }

    for e in journal.quality_issues() {
        if let RunEvent::QualityIssue { severity, message } = &e.event {
            println!("  quality [{severity}]: {message}");
        }
    }

    for e in journal.schema_changes() {
        if let RunEvent::SchemaChanged {
            added,
            removed,
            type_changed,
        } = &e.event
        {
            if !added.is_empty() {
                println!("  schema: +{}", added.join(", +"));
            }
            if !removed.is_empty() {
                println!("  schema: -{}", removed.join(", -"));
            }
            for (col, old, new) in type_changed {
                println!("  schema: {col} {old}→{new}");
            }
        }
    }

    if let Some(e) = journal.final_outcome()
        && let RunEvent::RunCompleted {
            error_message: Some(err),
            ..
        } = &e.event
    {
        let first_line = err.lines().next().unwrap_or(err);
        println!("  error:  {first_line}");
    }
}

/// The hint printed when the state DB has no runs yet.
pub(crate) fn never_run_hint(config_path: &str) -> String {
    format!(
        "No exports have been run yet.\n  \
         Run `rivet run --config {config_path}` first, then try `rivet state show` again."
    )
}

/// Column width for RUN ID and FILE in `rivet state files`.
const FILES_COL_W: usize = 40;

pub(crate) fn files_header() -> String {
    format!(
        "{:<w$} {:<w$} {:>8} {:>10} CREATED",
        "RUN ID",
        "FILE",
        "ROWS",
        "BYTES",
        w = FILES_COL_W
    )
}

pub(crate) fn files_row(
    run_id: &str,
    file_name: &str,
    rows: i64,
    bytes: &str,
    created_at: &str,
) -> String {
    format!(
        "{:<w$} {:<w$} {:>8} {:>10} {}",
        crate::redact::one_line(run_id),
        crate::redact::one_line(file_name),
        rows,
        bytes,
        created_at,
        w = FILES_COL_W
    )
}

#[cfg(test)]
mod tests {
    use crate::pipeline::cli::files_text;
    use crate::pipeline::finish_run;
    use crate::state::{CommandState, FilePart};

    use crate::config::Config;
    use crate::error::Result;
    use crate::journal::{RunEvent, RunJournal};
    use crate::pipeline::cli::{
        ACCEPTED, Owner, RESET_LEASES, accept_state, acceptance, belongs_to, boundary_value,
        bytes_cell, export_is_declared, files_header, files_row, is_zero_row_request,
        never_run_hint, open_for_export, owner_of, require_config, require_known_export,
        reset_chunk_checkpoint, reset_chunk_checkpoints_stuck, reset_family, reset_report,
        reset_state, retain_declared, scoped_metrics, scoped_union, select_progression,
        show_chunk_checkpoint, show_files, show_journal, show_metrics, show_progression,
        show_state,
    };
    use crate::pipeline::{chunked, partition_expand, planning};
    use crate::state::StateStore;

    #[test]
    fn the_bytes_column_shows_a_dash_for_a_run_that_wrote_nothing() {
        assert_eq!((bytes_cell(0), bytes_cell(4)), ("-".into(), "4 B".into()));
    }

    fn setup_dir() -> (tempfile::TempDir, String) {
        let dir = tempfile::TempDir::new().unwrap();
        let config_path = dir.path().join("rivet.yaml").to_str().unwrap().to_string();
        write_two_export_config(&config_path);
        (dir, config_path)
    }

    fn write_two_export_config(config_path: &str) {
        std::fs::write(
            config_path,
            br#"source:
  type: postgres
  url: postgresql://localhost/testdb
exports:
  - name: transactions
    query: "SELECT 1"
    mode: full
    format: parquet
    destination:
      type: local
      path: ./out
  - name: orders
    query: "SELECT 1"
    mode: full
    format: parquet
    destination:
      type: local
      path: ./out
"#,
        )
        .unwrap();
    }

    fn write_single_export_config(config_path: &str) {
        std::fs::write(
            config_path,
            br#"source:
  type: postgres
  url: postgresql://localhost/testdb
exports:
  - name: transactions
    query: "SELECT 1"
    mode: full
    format: parquet
    destination:
      type: local
      path: ./out
"#,
        )
        .unwrap();
    }

    fn open_state(dir: &tempfile::TempDir) -> StateStore {
        let db_path = dir.path().join(".rivet_state.db");
        StateStore::open_at_path(&db_path).unwrap()
    }

    fn make_journal(run_id: &str, export: &str) -> RunJournal {
        let mut j = RunJournal::new(run_id, export);
        j.record(RunEvent::FileWritten {
            file_name: "part0.parquet".into(),
            rows: 1_000,
            bytes: 65_536,
            part_index: 0,
        });
        j.record(RunEvent::RunCompleted {
            status: "success".into(),
            error_message: None,
            duration_ms: 1_500,
        });
        j
    }

    fn make_boundary(cursor: Option<&str>, chunk_index: Option<i64>) -> crate::state::Boundary {
        crate::state::Boundary {
            strategy: "incremental".into(),
            run_id: None,
            cursor: cursor.map(|s| s.to_string()),
            chunk_index,
            at: chrono::Utc::now(),
        }
    }

    #[test]
    fn boundary_value_cursor_takes_precedence_over_chunk_index() {
        let b = make_boundary(Some("2025-01-15"), Some(42));
        assert_eq!(boundary_value(&b), "2025-01-15");
    }

    #[test]
    fn boundary_value_chunk_index_used_when_no_cursor() {
        let b = make_boundary(None, Some(7));
        assert_eq!(boundary_value(&b), "chunk #7");
    }

    #[test]
    fn boundary_value_dash_when_neither_set() {
        let b = make_boundary(None, None);
        assert_eq!(boundary_value(&b), "-");
    }

    #[test]
    fn a_file_named_with_a_line_break_is_one_row() {
        let mut journal = RunJournal::new("r", "e");
        assert_eq!(files_text(&journal), "");
        for (file_name, rows, bytes) in [("a\nb.parquet", 2, 4), ("c.parquet", 3, 5)] {
            journal.record(RunEvent::FileWritten {
                file_name: file_name.into(),
                rows,
                bytes,
                part_index: 0,
            });
        }
        assert_eq!(
            files_text(&journal),
            "  files:  2  rows: 5  size: 9 B\n    - a\\nb.parquet  (2 rows, 4 B)\n    - c.parquet  (3 rows, 5 B)\n"
        );
        let row = files_row("a\nb_1", "a\nb.parquet", 1, "1 B", "now");
        assert_eq!(row.lines().count(), 1, "{row}");
        assert!(row.contains(r"a\nb_1") && row.contains(r"a\nb.parquet"));
    }

    #[test]
    fn state_files_run_id_column_fits_a_40_char_run_id() {
        let run_id = "transactions_historyy_20250115T143022999";
        assert_eq!(run_id.len(), 40, "fixture must be a realistic 40-char id");

        let header = files_header();
        let row = files_row(run_id, "orders_001.parquet", 50_000, "4.0KB", "2025-01-15");

        let header_file_at = header.find("FILE").unwrap();
        let row_file_at = row.find("orders_001.parquet").unwrap();
        assert_eq!(
            header_file_at, row_file_at,
            "a 40-char RUN ID must not push the FILE column out of alignment\nheader: {header}\nrow:    {row}"
        );
        assert!(
            row.starts_with(run_id),
            "run_id must not be truncated: {row}"
        );
    }

    #[test]
    fn show_state_never_run_hint_points_at_state_show() {
        let config_path = "rivet.yaml";
        let hint = never_run_hint(config_path);
        assert!(
            hint.contains(config_path),
            "the hint must name the operator's actual config: {hint}"
        );
        assert!(
            hint.contains("try `rivet state show` again"),
            "hint must name the runnable leaf command, not the bare group: {hint}"
        );
        assert!(
            !hint.contains("try `rivet state` again"),
            "must not point at the bare (subcommand-requiring) group: {hint}"
        );
    }

    #[test]
    fn show_metrics_unknown_export_bails_with_known_names() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        let err =
            show_metrics(&CommandState::of(&config_path), Some("ghost"), 10, false).unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("export 'ghost' is not defined"),
            "must name the unknown export, not say 'No metrics recorded yet': {msg}"
        );
        assert!(
            msg.contains("orders") && msg.contains("transactions"),
            "must list the declared exports so the user can spot the typo: {msg}"
        );
    }

    #[test]
    fn show_metrics_known_but_unrun_export_returns_ok() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        assert!(show_metrics(&CommandState::of(&config_path), Some("orders"), 10, false).is_ok());
    }

    #[test]
    fn show_journal_unknown_export_bails_with_known_names() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        let err = show_journal(&CommandState::of(&config_path), "ghost", 5, None).unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("export 'ghost' is not defined"),
            "must name the unknown export, not say 'No journal entries … yet': {msg}"
        );
        assert!(
            msg.contains("orders") && msg.contains("transactions"),
            "must list the declared exports: {msg}"
        );
    }

    #[test]
    fn show_journal_run_id_validates_export_and_cross_checks_ownership() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        let err =
            show_journal(&CommandState::of(&config_path), "ghost", 5, Some("run_xyz")).unwrap_err();
        assert!(
            format!("{err:#}").contains("export 'ghost' is not defined"),
            "unknown -e must be rejected even with --run-id: {err:#}"
        );
        state
            .journals()
            .store_journal(&make_journal("run_owned_by_orders", "orders"))
            .unwrap();
        drop(state);
        let err2 = show_journal(
            &CommandState::of(&config_path),
            "transactions",
            5,
            Some("run_owned_by_orders"),
        )
        .unwrap_err();
        let m = format!("{err2:#}");
        assert!(
            m.contains("belongs to export 'orders'") && m.contains("not 'transactions'"),
            "a run_id/-e mismatch must be a loud error: {m}"
        );
    }

    #[test]
    fn show_state_empty_db_returns_ok() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        assert!(show_state(&CommandState::of(&config_path), false).is_ok());
    }

    #[test]
    fn show_state_with_cursor_record_returns_ok() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        state
            .cursors()
            .update_legacy("orders", "2025-01-15")
            .unwrap();
        drop(state);
        assert!(show_state(&CommandState::of(&config_path), false).is_ok());
    }

    #[test]
    fn show_files_empty_returns_ok() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        assert!(show_files(&CommandState::of(&config_path), None, 10, false).is_ok());
    }

    #[test]
    fn show_files_with_record_returns_ok() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        state
            .parts()
            .record_file(FilePart {
                run_id: "r1",
                export_name: "orders",
                file_name: "orders_001.parquet",
                rows: 50_000,
                bytes: 4096,
                format: "parquet",
                compression: Some("zstd"),
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        drop(state);
        assert!(show_files(&CommandState::of(&config_path), Some("orders"), 10, false).is_ok());
    }

    #[test]
    fn inspect_handlers_reject_an_unknown_export() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        let unknown = [
            show_files(&CommandState::of(&config_path), Some("ghost"), 10, false),
            show_progression(&CommandState::of(&config_path), Some("ghost")),
            show_chunk_checkpoint(&CommandState::of(&config_path), "ghost", false),
        ];
        for r in unknown {
            let err = r.unwrap_err();
            assert!(
                format!("{err:#}").contains("export 'ghost' is not defined"),
                "a typo'd -e must be rejected, not read as empty-state: {err:#}"
            );
        }
        assert!(show_files(&CommandState::of(&config_path), Some("orders"), 10, false).is_ok());
        assert!(show_progression(&CommandState::of(&config_path), Some("orders")).is_ok());
        assert!(show_chunk_checkpoint(&CommandState::of(&config_path), "orders", false).is_ok());
    }

    #[test]
    fn show_metrics_empty_returns_ok() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        assert!(show_metrics(&CommandState::of(&config_path), None, 10, false).is_ok());
    }

    #[test]
    fn show_metrics_exercises_flag_and_duration_paths() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        state
            .metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: "orders".to_string(),
                run_id: "r1".to_string(),
                duration_ms: 1_500,
                total_rows: 50_000,
                peak_rss_mb: Some(42),
                status: "success".to_string(),
                error_message: None,
                tuning_profile: Some("balanced".to_string()),
                format: Some("parquet".to_string()),
                mode: Some("full".to_string()),
                files_produced: 1,
                bytes_written: 4096,
                retries: 3,
                validated: Some(true),
                schema_changed: Some(true),
                ..Default::default()
            })
            .unwrap();
        state
            .metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: "orders".to_string(),
                run_id: "r2".to_string(),
                duration_ms: 800,
                total_rows: 0,
                peak_rss_mb: None,
                status: "failed".to_string(),
                error_message: Some("timeout".to_string()),
                tuning_profile: None,
                format: None,
                mode: None,
                files_produced: 0,
                bytes_written: 0,
                retries: 0,
                validated: Some(false),
                schema_changed: None,
                ..Default::default()
            })
            .unwrap();
        drop(state);
        assert!(show_metrics(&CommandState::of(&config_path), Some("orders"), 10, false).is_ok());
    }

    #[test]
    fn scoped_metrics_excludes_foreign_config_exports() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        let seed = |s: &StateStore, export: &str, run: &str| {
            s.metrics()
                .record_metric_full(&crate::state::MetricRow {
                    export_name: export.to_string(),
                    run_id: run.to_string(),
                    duration_ms: 100,
                    total_rows: 10,
                    peak_rss_mb: None,
                    status: "success".to_string(),
                    error_message: None,
                    tuning_profile: None,
                    format: Some("parquet".to_string()),
                    mode: Some("full".to_string()),
                    files_produced: 1,
                    bytes_written: 0,
                    retries: 0,
                    validated: None,
                    schema_changed: None,
                    ..Default::default()
                })
                .unwrap();
        };
        seed(&state, "orders", "r1");
        seed(&state, "beta_foreign", "r2");
        let config = crate::config::Config::load(&config_path).unwrap();

        let scoped = scoped_metrics(&state, &config, None, 10).unwrap();
        assert!(
            scoped.iter().any(|m| m.export_name == "orders"),
            "a declared export must appear"
        );
        assert!(
            !scoped.iter().any(|m| m.export_name == "beta_foreign"),
            "a foreign export must be excluded: {:?}",
            scoped.iter().map(|m| &m.export_name).collect::<Vec<_>>()
        );
        assert!(scoped_metrics(&state, &config, None, 0).unwrap().is_empty());
    }

    #[test]
    fn inspect_list_queries_scope_to_config_exports() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        state
            .cursors()
            .update_legacy("orders", "2025-01-01")
            .unwrap();
        state
            .cursors()
            .update_legacy("beta_foreign", "2025-01-02")
            .unwrap();
        let f = |run: &str, export: &str, name: &str| {
            state
                .parts()
                .record_file(FilePart {
                    run_id: run,
                    export_name: export,
                    file_name: name,
                    rows: 10,
                    bytes: 100,
                    format: "parquet",
                    compression: None,
                    cursor_high: None,
                    content_fingerprint: "",
                    content_md5: "",
                })
                .unwrap();
        };
        f("r1", "orders", "o.parquet");
        f("r2", "beta_foreign", "b.parquet");
        let config = crate::config::Config::load(&config_path).unwrap();

        let cursors = retain_declared(state.cursors().list_all().unwrap(), &config, |s| {
            &s.export_name
        });
        assert!(cursors.iter().any(|c| c.export_name == "orders"));
        assert!(
            !cursors.iter().any(|c| c.export_name == "beta_foreign"),
            "list_all leaked a foreign config's cursor"
        );

        let files = scoped_union(
            &config,
            100,
            |n| state.parts().get_files(Some(n), 100),
            |x| &x.created_at,
        )
        .unwrap();
        assert!(files.iter().any(|x| x.export_name == "orders"));
        assert!(
            !files.iter().any(|x| x.export_name == "beta_foreign"),
            "get_files leaked a foreign config's file"
        );
    }

    #[test]
    fn is_zero_row_request_only_for_last_zero() {
        assert!(is_zero_row_request(0));
        assert!(!is_zero_row_request(1));
        assert!(!is_zero_row_request(20));
    }

    #[test]
    fn show_journal_empty_returns_ok() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        assert!(show_journal(&CommandState::of(&config_path), "orders", 5, None).is_ok());
    }

    #[test]
    fn show_journal_with_entry_returns_ok() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        state
            .journals()
            .store_journal(&make_journal("run_001", "orders"))
            .unwrap();
        drop(state);
        assert!(show_journal(&CommandState::of(&config_path), "orders", 5, None).is_ok());
    }

    #[test]
    fn show_journal_by_run_id_not_found_returns_ok() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        assert!(
            show_journal(
                &CommandState::of(&config_path),
                "orders",
                5,
                Some("no_such_run")
            )
            .is_ok()
        );
    }

    #[test]
    fn show_journal_by_run_id_found_returns_ok() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        state
            .journals()
            .store_journal(&make_journal("run_xyz", "orders"))
            .unwrap();
        drop(state);
        assert!(
            show_journal(
                &CommandState::of(&config_path),
                "orders",
                5,
                Some("run_xyz")
            )
            .is_ok()
        );
    }

    #[test]
    fn reset_state_returns_ok() {
        let (dir, config_path) = setup_dir();
        write_two_export_config(&config_path);
        let state = open_state(&dir);
        state.cursors().update_legacy("orders", "100").unwrap();
        drop(state);
        assert!(reset_state(&CommandState::of(&config_path), "orders").is_ok());
    }

    #[test]
    fn reset_state_unknown_export_bails_with_hint() {
        let (_dir, config_path) = setup_dir();
        write_two_export_config(&config_path);
        let err = reset_state(&CommandState::of(&config_path), "ghost").unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("export 'ghost' not found"),
            "must name the missing export: {msg}"
        );
        assert!(
            msg.contains("orders") && msg.contains("transactions"),
            "must list the declared exports so the user can spot the typo: {msg}"
        );
        assert!(
            msg.contains("rivet state show"),
            "must point at a follow-up command: {msg}"
        );
    }

    /// A config declaring `a` and `ab` (partitioned by day), `mo` (partitioned by month), all incremental, `a__x` and `p` (plain incremental) and `full_by_day` (partitioned, full).
    fn write_partition_config(config_path: &str) {
        let export = |name: &str, extra: &str, mode: &str| {
            let path = if extra.is_empty() {
                "./out"
            } else {
                "./out/{partition}"
            };
            format!(
                "  - name: {name}\n    query: \"SELECT 1\"\n    mode: {mode}\n    cursor_column: id\n    format: parquet\n{extra}    destination:\n      type: local\n      path: {path}\n"
            )
        };
        let by = "    partition_by: d\n";
        let yaml = format!(
            "source:\n  type: postgres\n  url: postgresql://localhost/testdb\nexports:\n{}{}{}{}{}{}",
            export("a", by, "incremental"),
            export("a__x", "", "incremental"),
            export("ab", by, "incremental"),
            export(
                "mo",
                "    partition_by: d\n    partition_granularity: month\n",
                "incremental"
            ),
            export("p", "", "incremental"),
            export("full_by_day", by, "full").replace("    cursor_column: id\n", ""),
        );
        std::fs::write(config_path, yaml).unwrap();
    }

    fn partition_setup(held: &[&str]) -> (tempfile::TempDir, String, StateStore) {
        let (dir, config_path) = setup_dir();
        write_partition_config(&config_path);
        let state = open_state(&dir);
        for name in held {
            state.cursors().update_legacy(name, "7").unwrap();
            state
                .progression()
                .record_committed_incremental(name, "", "7", "run")
                .unwrap();
        }
        (dir, config_path, state)
    }

    fn held_names(state: &StateStore) -> Vec<String> {
        state.cursors().stored_export_names("").unwrap()
    }

    #[test]
    fn owner_of_names_the_declared_export_or_the_parent_whose_label_the_name_carries() {
        let (_dir, config_path) = setup_dir();
        write_partition_config(&config_path);
        let config = Config::load(&config_path).unwrap();
        let owner = |name: &str| match owner_of(&config, name) {
            Some(Owner::Declared(e)) => format!("declared {}", e.name),
            Some(Owner::PartitionChild(e)) => format!("child of {}", e.name),
            None => "none".to_string(),
        };
        for (name, want) in [
            ("a", "declared a"),
            ("a__x", "declared a__x"),
            ("ab", "declared ab"),
            ("a__2026-01-01", "child of a"),
            ("a__null", "child of a"),
            ("a__x__2026-01-01", "none"),
            ("ab__2026-01-01", "child of ab"),
            ("mo__2026-01", "child of mo"),
            ("mo__2026-01-01", "child of mo"),
            ("a__2026-01", "child of a"),
            ("a__2026", "child of a"),
            ("a__archive", "none"),
            ("a__typo", "none"),
            ("a__2026-1-1", "none"),
            ("a__2026-02-30", "none"),
            ("a__NULL", "none"),
            ("a__", "none"),
            ("a_x", "none"),
            ("abc__2026-01-01", "none"),
            ("p__2026-01-01", "none"),
            ("full_by_day__2026-01-01", "child of full_by_day"),
            ("ghost", "none"),
        ] {
            assert_eq!(owner(name), want, "{name}");
        }
    }

    #[test]
    fn reset_of_a_partitioned_export_clears_every_child_and_nothing_else() {
        let held = [
            "a",
            "a__2026-01-01",
            "a__2026-01-02",
            "a__x",
            "ab__2026-01-01",
            "p",
        ];
        let (_dir, config_path, state) = partition_setup(&held);
        reset_state(&CommandState::of(&config_path), "a").unwrap();
        assert_eq!(held_names(&state), ["a__x", "ab__2026-01-01", "p"]);
        let progression = state.progression().list_progression("").unwrap();
        let names: Vec<&str> = progression.iter().map(|p| p.export_name.as_str()).collect();
        assert_eq!(names, ["a__x", "ab__2026-01-01", "p"]);
    }

    #[test]
    fn reset_of_a_partition_child_clears_that_child_only() {
        let held = ["a__2026-01-01", "a__2026-01-02", "ab__2026-01-01"];
        let (_dir, config_path, state) = partition_setup(&held);
        reset_state(&CommandState::of(&config_path), "a__2026-01-02").unwrap();
        assert_eq!(held_names(&state), ["a__2026-01-01", "ab__2026-01-01"]);
        assert_eq!(state.progression().list_progression("").unwrap().len(), 2);
    }

    #[test]
    fn reset_of_a_child_the_state_does_not_hold_is_refused_naming_the_partitions_held() {
        let (_dir, config_path, state) = partition_setup(&["a", "a__2026-01-01", "p"]);
        let err = reset_state(&CommandState::of(&config_path), "a__1999-01-01").unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_CLI_EXPORT_UNKNOWN")
        );
        let said = format!("{err:#}");
        assert!(
            said.contains(
                "export 'a__1999-01-01' is a partition of 'a' but holds no progress on this source."
            ),
            "{said}"
        );
        assert!(
            said.contains("Partitions held: a__2026-01-01\n"),
            "the parent is no partition of itself: {said}"
        );
        assert!(
            said.contains(&format!(
                "`rivet state reset -c {config_path} --export a` starts every partition over."
            )),
            "{said}"
        );
        assert_eq!(held_names(&state), ["a", "a__2026-01-01", "p"]);
    }

    #[test]
    fn reset_of_a_name_that_is_no_partition_child_is_still_unknown() {
        let (_dir, config_path, state) = partition_setup(&["a__2026-01-01", "p"]);
        for name in [
            "a_2026-01-01",
            "a__",
            "p__2026-01-01",
            "abc__2026-01-01",
            "a__archive",
            "a__typo",
            "a__x__2026-01-01",
        ] {
            let err = reset_state(&CommandState::of(&config_path), name).unwrap_err();
            assert!(
                format!("{err:#}").contains(&format!("export '{name}' not found")),
                "{name}"
            );
        }
        assert_eq!(held_names(&state), ["a__2026-01-01", "p"]);
    }

    #[test]
    fn reset_report_names_the_children_only_when_there_are_some() {
        let one = vec!["a".to_string()];
        assert_eq!(reset_report(&one), "State reset for export 'a'");
        let two = vec!["a".to_string(), "a__1".to_string()];
        assert_eq!(
            reset_report(&two),
            "State reset for export 'a'\n  and its 1 partition(s): a__1"
        );
        let three = vec!["a".to_string(), "a__1".to_string(), "a__2".to_string()];
        assert_eq!(
            reset_report(&three),
            "State reset for export 'a'\n  and its 2 partition(s): a__1, a__2"
        );
    }

    #[test]
    fn reset_of_a_plain_export_clears_it_and_no_other() {
        let (_dir, config_path, state) = partition_setup(&["a__x", "a__x__2026-01-01", "p"]);
        reset_state(&CommandState::of(&config_path), "a__x").unwrap();
        assert_eq!(held_names(&state), ["a__x__2026-01-01", "p"]);
    }

    /// A reset of `parent` and its partitions on `state` while `run` takes the last partition's lease after the probe says it is half done, keeps what the batch left, and is finished by the repeat.
    fn assert_half_done_reset_is_said(
        state: &StateStore,
        run: &StateStore,
        config_path: &str,
        parent: &str,
    ) {
        let source = Config::load(config_path).unwrap().source.state_key();
        let children: Vec<String> = (1..=RESET_LEASES + 4)
            .map(|day| format!("{parent}__2026-01-{day:02}"))
            .collect();
        let family: Vec<String> = std::iter::once(parent.to_string())
            .chain(children.iter().cloned())
            .collect();
        for name in &family {
            state.cursors().update_legacy(name, "7").unwrap();
            state
                .progression()
                .record_committed_incremental(name, "", "7", "run")
                .unwrap();
        }
        let held = || {
            let mut names = state.cursors().stored_export_names("").unwrap();
            names.retain(|n| n == parent || n.starts_with(&format!("{parent}__")));
            names
        };
        let last = children.last().unwrap();
        let mut live = None;
        let err = reset_family(state, &source, &family, config_path, || {
            live = crate::pipeline::chunked::try_run_lease(run, last, &source).unwrap();
            assert!(live.is_some(), "the run takes the lease after the probe");
        })
        .unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_RUN_IN_PROGRESS")
        );
        let said = format!("{err:#}");
        assert!(
            said.contains(&format!(
                "16 of {} partition(s) were already reset and '{parent}' kept its state, so the reset is half done; `rivet state reset -c {config_path} --export {parent}` finishes it once the run ends",
                children.len()
            )),
            "{said}"
        );
        assert!(!said.contains("nothing was done"), "{said}");
        assert_eq!(held(), {
            let mut left = vec![parent.to_string()];
            left.extend(children[RESET_LEASES..].iter().cloned());
            left.sort();
            left
        });
        drop(live);
        reset_family(state, &source, &family, config_path, || {}).unwrap();
        assert_eq!(held(), Vec::<String>::new());
    }

    #[test]
    fn a_reset_that_names_no_export_is_refused_by_code() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        let err = reset_family(&state, "src", &[], &config_path, || {}).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_RUN_INVARIANT", 6);
    }

    #[test]
    fn a_run_taking_a_partition_lease_after_the_probe_leaves_a_reset_that_says_it_is_half_done() {
        let (dir, config_path) = setup_dir();
        write_partition_config(&config_path);
        let state = open_state(&dir);
        let run = StateStore::open(&config_path).unwrap();
        assert_half_done_reset_is_said(&state, &run, &config_path, "a");
    }

    #[test]
    fn a_run_taking_a_partition_lease_after_the_probe_leaves_a_reset_that_says_it_is_half_done_on_a_postgres_state()
     {
        let (Some(state), Some(run)) = (
            StateStore::postgres_for_test(),
            StateStore::postgres_for_test(),
        ) else {
            return;
        };
        let (_dir, config_path) = setup_dir();
        write_partition_config(&config_path);
        let parent = format!("half_{}", std::process::id());
        assert_half_done_reset_is_said(&state, &run, &config_path, &parent);
    }

    #[test]
    fn a_run_taking_the_first_partition_lease_after_the_probe_leaves_a_reset_that_did_nothing() {
        let (_dir, config_path, state) = partition_setup(&["a", "a__2026-01-01"]);
        let source = Config::load(&config_path).unwrap().source.state_key();
        let family = vec!["a".to_string(), "a__2026-01-01".to_string()];
        let run = StateStore::open(&config_path).unwrap();
        let mut live = None;
        let err = reset_family(&state, &source, &family, &config_path, || {
            live = crate::pipeline::chunked::try_run_lease(&run, "a__2026-01-01", &source).unwrap();
        })
        .unwrap_err();
        let said = format!("{err:#}");
        assert!(!said.contains("half done"), "{said}");
        assert_eq!(held_names(&state), ["a", "a__2026-01-01"]);
    }

    /// The cursor of `name` on `source`, and a boundary when `boundary`.
    fn put_child(state: &StateStore, name: &str, source: &str, boundary: bool) {
        let key = crate::state::ProgressKey {
            export_name: name.into(),
            source: source.into(),
            superseded_source: None,
            stream: String::new(),
            schema: String::new(),
            population: String::new(),
            column: Some("id".into()),
            landing: Default::default(),
            mode: "incremental",
            continues_high_water: true,
            resumable: true,
            shape: Default::default(),
        };
        state.cursors().update_with_column(&key, "7").unwrap();
        if boundary {
            state
                .progression()
                .record_committed_incremental(name, "", "7", "run")
                .unwrap();
        }
    }

    /// Every `(export, source)` cursor row of the state in `dir`.
    fn cursor_rows(dir: &tempfile::TempDir) -> Vec<(String, String)> {
        let db = rusqlite::Connection::open(dir.path().join(".rivet_state.db")).unwrap();
        let mut q = db
            .prepare("SELECT export_name, prefix FROM export_state ORDER BY 1, 2")
            .unwrap();
        q.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    }

    #[test]
    fn reset_of_a_partitioned_export_takes_a_child_stored_under_a_respelled_source() {
        let (dir, config_path, state) = partition_setup(&[]);
        let source = Config::load(&config_path).unwrap().source.state_key();
        let respelled = source.replacen(":5432", "", 1);
        assert_ne!(respelled, source, "fixture: a spelling without the port");
        assert_eq!(crate::config::canonical_source_key(&respelled), source);
        put_child(&state, "a", &source, true);
        put_child(&state, "a__2026-01-01", &respelled, false);
        reset_state(&CommandState::of(&config_path), "a").unwrap();
        assert_eq!(cursor_rows(&dir), Vec::<(String, String)>::new());
    }

    #[test]
    fn reset_of_a_partitioned_export_leaves_the_partitions_of_another_source() {
        let (dir, config_path, state) = partition_setup(&[]);
        let source = Config::load(&config_path).unwrap().source.state_key();
        let other = "postgres://other.host:5432/db";
        put_child(&state, "a", &source, true);
        put_child(&state, "a__2026-01-01", &source, true);
        put_child(&state, "a__2026-02-01", other, true);
        assert_eq!(
            state.cursors().stored_export_names(&source).unwrap(),
            ["a", "a__2026-01-01"],
            "the partitions this source holds"
        );
        reset_state(&CommandState::of(&config_path), "a").unwrap();
        assert_eq!(
            cursor_rows(&dir),
            [("a__2026-02-01".to_string(), other.to_string())]
        );
        let kept: Vec<String> = state
            .progression()
            .list_progression("")
            .unwrap()
            .into_iter()
            .map(|p| p.export_name)
            .collect();
        assert_eq!(
            kept,
            ["a__2026-02-01"],
            "the other source keeps its boundary"
        );
    }

    #[test]
    fn state_show_and_progression_list_the_partition_children() {
        let (_dir, config_path, _state) =
            partition_setup(&["a__2026-01-01", "ab__2026-01-02", "ghost", "p"]);
        let config = Config::load(&config_path).unwrap();
        let state = StateStore::open(&config_path).unwrap();
        let shown: Vec<String> =
            retain_declared(state.cursors().list_all().unwrap(), &config, |s| {
                &s.export_name
            })
            .into_iter()
            .map(|s| s.export_name)
            .collect();
        assert_eq!(shown, ["a__2026-01-01", "ab__2026-01-02", "p"]);
        assert!(belongs_to(&config, "a__2026-01-01", "a"));
        assert!(belongs_to(&config, "a__2026-01-01", "a__2026-01-01"));
        assert!(!belongs_to(&config, "ab__2026-01-01", "a"));
        assert!(!belongs_to(&config, "a__x", "a"));
    }

    #[test]
    fn progression_of_a_child_shows_that_child_and_of_the_parent_shows_the_family() {
        let held = [
            "a",
            "a__2026-01-01",
            "a__2026-01-02",
            "a__x",
            "ab__2026-01-01",
            "ghost",
        ];
        let (_dir, config_path, state) = partition_setup(&held);
        let config = Config::load(&config_path).unwrap();
        let shown = |export: Option<&str>| -> Vec<String> {
            select_progression(
                &config,
                state.progression().list_progression("").unwrap(),
                export,
            )
            .into_iter()
            .map(|p| p.export_name)
            .collect()
        };
        assert_eq!(shown(Some("a__2026-01-02")), ["a__2026-01-02"]);
        assert_eq!(shown(Some("a")), ["a", "a__2026-01-01", "a__2026-01-02"]);
        assert_eq!(shown(Some("a__x")), ["a__x"]);
        assert_eq!(
            shown(None),
            [
                "a",
                "a__2026-01-01",
                "a__2026-01-02",
                "a__x",
                "ab__2026-01-01"
            ]
        );
        assert!(show_progression(&CommandState::of(&config_path), Some("a__2026-01-02")).is_ok());
    }

    #[test]
    fn an_export_scoped_command_refuses_a_name_that_is_no_declared_export_or_held_child() {
        let (_dir, config_path, _state) = partition_setup(&["a__2026-01-01", "p"]);
        let config = Config::load(&config_path).unwrap();
        let open = |name: &str| {
            open_for_export(&config, &CommandState::of(&config_path), Some(name)).map(|_| ())
        };
        for name in ["a__typo", "a__archive", "ghost", "p__2026-01-01"] {
            let err = open(name).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_CLI_EXPORT_UNKNOWN", 1);
            assert!(
                format!("{err:#}").contains(&format!("export '{name}' is not defined in")),
                "{name}"
            );
        }
        for unheld in ["a__1999-01-01", "a__2026-01", "a__2026"] {
            let err = open(unheld).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_CLI_EXPORT_UNKNOWN", 1);
            assert!(
                format!("{err:#}").contains(&format!(
                    "export '{unheld}' is a partition of 'a' but the state holds nothing for it."
                )),
                "{err:#}"
            );
        }
        for name in ["a__2026-01-01", "a", "p", "a__x"] {
            open(name).unwrap_or_else(|e| panic!("{name}: {e:#}"));
        }
        for refused in [
            show_files(&CommandState::of(&config_path), Some("a__typo"), 10, false),
            show_metrics(&CommandState::of(&config_path), Some("a__typo"), 10, false),
            show_chunk_checkpoint(&CommandState::of(&config_path), "a__typo", false),
            show_journal(&CommandState::of(&config_path), "a__typo", 10, None),
            show_progression(&CommandState::of(&config_path), Some("a__typo")),
        ] {
            crate::error::assert_coded(&refused.unwrap_err(), "RIVET_CLI_EXPORT_UNKNOWN", 1);
        }
    }

    #[test]
    fn reset_of_a_partitioned_export_leaves_a_progression_only_partition_of_another_source() {
        let (_dir, config_path, state) = partition_setup(&[]);
        let source = Config::load(&config_path).unwrap().source.state_key();
        let other = "postgres://other.host:5432/db";
        state
            .progression()
            .record_committed_chunked("a", "", 1, "r")
            .unwrap();
        for (name, from) in [("a__2026-01-01", source.as_str()), ("a__2026-01-02", other)] {
            state
                .chunk_runs()
                .open_chunk_run(
                    &crate::state::ProgressKey::chunked(name, from),
                    &format!("run_{name}"),
                    "h",
                    3,
                    &[(1, 10)],
                )
                .unwrap();
            state.cursors().reset(name, from).unwrap();
            state
                .progression()
                .record_committed_chunked(name, "", 3, "r")
                .unwrap();
        }
        reset_state(&CommandState::of(&config_path), "a").unwrap();
        let kept: Vec<String> = state
            .progression()
            .list_progression("")
            .unwrap()
            .into_iter()
            .map(|p| p.export_name)
            .collect();
        assert_eq!(kept, ["a__2026-01-02"]);
    }

    #[test]
    fn accept_of_a_partitioned_export_or_its_child_is_refused_by_code() {
        let (_dir, config_path, state) = partition_setup(&["a__2026-01-01"]);
        for name in ["a", "a__2026-01-01"] {
            let err = accept_state(
                crate::pipeline::TEST_ASSEMBLY,
                &CommandState::of(&config_path),
                name,
                None,
            )
            .unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_STATE_ACCEPT_PARTITIONED"),
                "{name}"
            );
            let said = format!("{err:#}");
            assert!(
                said.contains("the progress of 'a' is held per partition, so nothing was changed."),
                "{said}"
            );
            assert!(
                said.contains(&format!("`rivet state reset -c {config_path} --export a` starts every partition over with a full pass.")),
                "{said}"
            );
        }
        assert_eq!(held_names(&state), ["a__2026-01-01"]);
    }

    /// Progress the partitions hold under another spelling of the server is moved by accept: all of them for the export, one for a partition, none beside a live run of it.
    #[test]
    fn accept_moves_the_partitions_held_under_another_spelling_of_the_server() {
        const DAY: &str = "a__2026-01-01";
        const NULL: &str = "a__null";
        const OTHER: &str = "ab__2026-01-01";
        const LOOPBACK: &str = "postgres://127.0.0.1:5432/testdb";
        const LOCALHOST: &str = "postgres://localhost:5432/testdb";
        for (asked, moved) in [("a", vec![DAY, NULL]), (NULL, vec![NULL])] {
            let (dir, config_path, state) = partition_setup(&[]);
            let config = Config::load(&config_path).unwrap();
            for name in [DAY, NULL, OTHER] {
                let Some(Owner::PartitionChild(parent)) = owner_of(&config, name) else {
                    panic!("{name} is a partition");
                };
                let child = partition_expand::child_named(&parent, name).unwrap();
                let engines = crate::pipeline::TEST_ENGINES;
                let plan =
                    planning::build_plan_coded(engines, &config, &child, dir.path(), None).unwrap();
                let key = crate::state::ProgressKey {
                    source: LOOPBACK.into(),
                    ..plan.progress_key()
                };
                state.cursors().update_with_column(&key, "7").unwrap();
            }
            let accept = || {
                accept_state(
                    crate::pipeline::TEST_ASSEMBLY,
                    &CommandState::of(&config_path),
                    asked,
                    None,
                )
            };
            let run = state
                .leases()
                .try_load_lease(&chunked::run_lease_key(NULL, LOOPBACK))
                .unwrap()
                .expect("a live run");
            let stopped = accept().unwrap_err();
            assert_eq!(
                crate::error::error_code(&stopped),
                Some("RIVET_STATE_RUN_IN_PROGRESS")
            );
            let said = format!("{stopped:#}");
            assert_eq!(said.contains("already moved"), asked == "a", "{said}");
            assert_eq!(said.contains("1 partition(s) of 'a'"), asked == "a");
            drop(run);
            accept().unwrap();
            for name in [DAY, NULL, OTHER] {
                let here = state
                    .cursors()
                    .get(name, LOCALHOST)
                    .unwrap()
                    .last_cursor_value;
                assert_eq!(here.is_some(), moved.contains(&name), "{asked}: {name}");
            }
            let journal = state.journals().recent_journals(NULL, 1).unwrap();
            let kept = journal.first().and_then(acceptance).unwrap_or_default();
            let way = format!("held on source `{LOOPBACK}` is moved onto source `{LOCALHOST}`");
            assert!(kept.contains(&way), "{kept}");
            let again = accept().unwrap_err();
            assert_eq!(
                crate::error::error_code(&again),
                Some("RIVET_STATE_ACCEPT_PARTITIONED")
            );
        }
    }

    /// A config with one incremental export `orders` whose filter is `filter`, a cdc export and `source`.
    fn write_accept_config(config_path: &str, source: &str, filter: &str) {
        let yaml = format!(
            "source:\n  type: mysql\n  {source}\nexports:\n  - name: orders\n\
             \x20   query: \"SELECT id FROM orders WHERE {filter}\"\n    mode: incremental\n\
             \x20   cursor_column: ${{cursor}}\n    format: parquet\n\
             \x20   destination: {{ type: local, path: ./out }}\n  - name: changes\n\
             \x20   tables: [orders]\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: {{ checkpoint: ./c.ckpt }}\n    destination: {{ type: local, path: ./cdc }}\n"
        );
        std::fs::write(config_path, yaml).unwrap();
    }

    /// `state accept` of a stream whose tables a run recorded asks the source which tables the names stand for now.
    #[test]
    fn accept_of_a_stream_asks_which_tables_its_names_stand_for() {
        let (_dir, config_path) = setup_dir();
        write_accept_config(&config_path, "url: mysql://localhost/testdb", "a = 1");
        let written = std::fs::read_to_string(&config_path).unwrap();
        std::fs::write(&config_path, written.replace("mysql", "postgres")).unwrap();
        let by = [("cursor".to_string(), "id".to_string())].into();
        let accept = || {
            accept_state(
                crate::pipeline::TEST_ASSEMBLY,
                &CommandState::of(&config_path),
                "changes",
                Some(&by),
            )
        };
        accept().expect("nothing recorded, so there is nothing to ask");
        let state = StateStore::open(&config_path).unwrap();
        let config = Config::load_with_params(&config_path, Some(&by)).unwrap();
        let stream = &config.exports[1];
        let tables = ["orders".to_string()];
        let key = crate::state::ProgressKey::cdc(&stream.name, &config.source.state_key(), &tables);
        let to = stream.destination.state_key();
        state.baselines().record_captured_tables(&key, &to).unwrap();
        let numbers = [("orders".to_string(), "1".to_string())].into();
        state
            .baselines()
            .record_captured_numbers(&key, &to, &numbers)
            .unwrap();
        let unasked = accept().unwrap_err();
        assert!(
            format!("{unasked:#}").contains("reads nothing"),
            "{unasked:#}"
        );
    }

    /// The journals `rivet state accept` left for `orders`, as (run id, status, message).
    fn acceptances(state: &StateStore) -> Vec<(String, String, String)> {
        let journals = state.journals().recent_journals("orders", 10).unwrap();
        let said = |j: &RunJournal| {
            let status = match j.final_outcome().map(|e| &e.event) {
                Some(RunEvent::RunCompleted { status, .. }) => status.clone(),
                _ => String::new(),
            };
            let message = acceptance(j).unwrap_or_default().to_string();
            (j.run_id.clone(), status, message)
        };
        journals.iter().map(said).collect()
    }

    /// Only the event `state accept` records is an acceptance: a run's own warning is not one.
    #[test]
    fn a_runs_warning_is_not_an_acceptance() {
        let journal = |context: &str| {
            let mut j = make_journal("run_1", "orders");
            j.record(RunEvent::Warning {
                context: context.into(),
                message: "kept".into(),
            });
            j
        };
        assert_eq!(acceptance(&journal("finalize")), None);
        assert_eq!(acceptance(&journal(ACCEPTED)), Some("kept"));
        assert_eq!(acceptance(&make_journal("run_2", "orders")), None);
    }

    /// `state accept` re-binds the row a run is refused for, journals it once, and stops with nothing changed for another column, a cdc export, an unknown export, an unresolved source or a live run.
    #[test]
    fn state_accept_keeps_the_cursor_and_journals_the_acceptance() {
        let (dir, config_path) = setup_dir();
        let url = "url: mysql://localhost/testdb";
        let by = |column: &str| -> std::collections::BTreeMap<String, String> {
            [("cursor".to_string(), column.to_string())].into()
        };
        let key = |filter: &str, column: &str| {
            write_accept_config(&config_path, url, filter);
            let config = Config::load_with_params(&config_path, Some(&by(column))).unwrap();
            let export = &config.exports[0];
            let params = by(column);
            crate::plan::build_plan(
                crate::pipeline::TEST_ENGINES.of,
                &config,
                export,
                dir.path(),
                Some(&params),
            )
            .unwrap()
            .progress_key()
        };
        let state = open_state(&dir);
        let (wrote, edited) = (key("spent = 1", "id"), key("spent = 0", "id"));
        state.cursors().update_with_column(&wrote, "10").unwrap();
        let row = |state: &StateStore| {
            let cursor = state.cursors().get("orders", &wrote.source).unwrap();
            (
                cursor.last_cursor_value.unwrap_or_default(),
                state.progress().claim(wrote.clone()).is_ok(),
                state.progress().claim(edited.clone()).is_ok(),
            )
        };
        let refused = ("10".to_string(), true, false);
        for cycle in 1..=2 {
            let err = state
                .progress()
                .claim(edited.clone())
                .err()
                .expect("refused");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_STATE_CURSOR_STREAM_MISMATCH"),
                "cycle {cycle}"
            );
        }

        let stopped = |r: Result<()>, want: &str| {
            let said = format!("{:#}", r.expect_err(want));
            assert!(said.contains(want), "{said}");
            assert_eq!(row(&state), refused, "{want}");
            assert_eq!(acceptances(&state), [], "{want}");
        };
        stopped(
            accept_state(
                crate::pipeline::TEST_ASSEMBLY,
                &CommandState::of(&config_path),
                "orders",
                None,
            ),
            "'${cursor}' in the config is unresolved",
        );
        stopped(
            accept_state(
                crate::pipeline::TEST_ASSEMBLY,
                &CommandState::of(&config_path),
                "ghost",
                Some(&by("id")),
            ),
            "export 'ghost' is not defined",
        );
        accept_state(
            crate::pipeline::TEST_ASSEMBLY,
            &CommandState::of(&config_path),
            "changes",
            Some(&by("id")),
        )
        .expect("a cdc export: no-op");
        assert_eq!(row(&state), refused, "a cdc export has nothing to accept");
        assert_eq!(
            state
                .journals()
                .recent_journals("changes", 10)
                .unwrap()
                .len(),
            0
        );
        stopped(
            accept_state(
                crate::pipeline::TEST_ASSEMBLY,
                &CommandState::of(&config_path),
                "orders",
                Some(&by("updated_at")),
            ),
            "the stored cursor `10` was written for `id`",
        );
        write_accept_config(&config_path, "url_env: RIVET_ACC_UNSET_URL", "spent = 0");
        stopped(
            accept_state(
                crate::pipeline::TEST_ASSEMBLY,
                &CommandState::of(&config_path),
                "orders",
                Some(&by("id")),
            ),
            "the source did not resolve — nothing was changed",
        );
        write_accept_config(&config_path, url, "spent = 0");
        let source = crate::config::Config::load_with_params(&config_path, Some(&by("id")))
            .unwrap()
            .source
            .state_key();
        let held = crate::pipeline::chunked::try_run_lease(&state, "orders", &source)
            .unwrap()
            .expect("a live run's lease");
        for _cycle in 1..=2 {
            let refused = accept_state(
                crate::pipeline::TEST_ASSEMBLY,
                &CommandState::of(&config_path),
                "orders",
                Some(&by("id")),
            );
            let err = refused.expect_err("an accept against a live run");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_STATE_RUN_IN_PROGRESS")
            );
            stopped(Err(err), "cannot accept its edited query");
        }
        drop(held);

        accept_state(
            crate::pipeline::TEST_ASSEMBLY,
            &CommandState::of(&config_path),
            "orders",
            Some(&by("id")),
        )
        .unwrap();
        assert_eq!(row(&state), ("10".to_string(), false, true));
        let journaled = acceptances(&state);
        let [(run_id, status, message)] = journaled.as_slice() else {
            panic!("one acceptance is journaled: {journaled:?}");
        };
        assert!(run_id.starts_with("orders_accept_"), "{run_id}");
        assert_eq!(status, "accepted");
        assert_eq!(
            message,
            "stored progress (cursor `10`) written reading `orders (from ? where spent = 1)` is \
             kept for `orders (from ? where spent = 0)` by `rivet state accept`"
        );
        let again = accept_state(
            crate::pipeline::TEST_ASSEMBLY,
            &CommandState::of(&config_path),
            "orders",
            Some(&by("id")),
        )
        .unwrap_err();
        assert!(
            format!("{again:#}").contains("the test engine reads nothing"),
            "an accept with no edit to keep asks the source for its newest row: {again:#}"
        );
        assert_eq!(
            acceptances(&state).len(),
            1,
            "an accept that changed nothing journals nothing"
        );
        let literal = std::fs::read_to_string(&config_path).unwrap();
        std::fs::write(&config_path, literal.replace("${cursor}", "id")).unwrap();
        assert!(show_journal(&CommandState::of(&config_path), "orders", 5, None).is_ok());
    }

    /// Where the login picks the schema, `state accept` asks the source which one it is keeping the progress for, and changes nothing when it gets no answer.
    #[test]
    fn state_accept_changes_nothing_when_the_source_does_not_say_what_it_reads() {
        let (dir, config_path) = setup_dir();
        write_accept_config(&config_path, "url: mysql://localhost/testdb", "spent = 1");
        let postgres = std::fs::read_to_string(&config_path)
            .unwrap()
            .replace("mysql", "postgresql")
            .replace("type: postgresql", "type: postgres");
        std::fs::write(&config_path, postgres).unwrap();
        let by_id = [("cursor".to_string(), "id".to_string())].into();
        let refused = accept_state(
            crate::pipeline::TEST_ASSEMBLY,
            &CommandState::of(&config_path),
            "orders",
            Some(&by_id),
        );
        let said = format!("{:#}", refused.unwrap_err());
        assert!(said.contains("the test engine reads nothing"), "{said}");
        assert_eq!(acceptances(&open_state(&dir)), []);
    }

    #[test]
    fn reset_chunk_checkpoint_on_empty_db_returns_ok() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        assert!(reset_chunk_checkpoint(&CommandState::of(&config_path), "orders").is_ok());
    }

    #[test]
    fn reset_chunk_checkpoint_unknown_export_bails_with_hint() {
        let (_dir, config_path) = setup_dir();
        let err = reset_chunk_checkpoint(&CommandState::of(&config_path), "ghost").unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("export 'ghost' not found"),
            "must name the missing export: {msg}"
        );
        assert!(
            msg.contains("orders") && msg.contains("transactions"),
            "must list the declared exports so the user can spot the typo: {msg}"
        );
    }

    #[test]
    fn inspect_commands_bail_on_nonexistent_config() {
        let dir = tempfile::TempDir::new().unwrap();
        let missing = dir
            .path()
            .join("does_not_exist.yaml")
            .to_str()
            .unwrap()
            .to_string();

        for res in [
            show_state(&CommandState::of(&missing), false),
            show_files(&CommandState::of(&missing), None, 10, false),
            show_metrics(&CommandState::of(&missing), None, 10, false),
            show_progression(&CommandState::of(&missing), None),
            show_journal(&CommandState::of(&missing), "orders", 5, None),
            show_chunk_checkpoint(&CommandState::of(&missing), "orders", false),
            reset_state(&CommandState::of(&missing), "orders"),
            reset_chunk_checkpoint(&CommandState::of(&missing), "orders"),
        ] {
            let err = res.expect_err("nonexistent config must error, not exit Ok");
            assert!(
                format!("{err:#}").contains("does_not_exist.yaml"),
                "error must name the missing config path: {err:#}"
            );
        }

        assert!(
            !dir.path().join(".rivet_state.db").exists(),
            "a bad-config inspect must not leak a fresh .rivet_state.db"
        );
    }

    #[test]
    fn reset_chunk_checkpoints_stuck_no_rows_returns_ok() {
        let (dir, config_path) = setup_dir();
        write_two_export_config(&config_path);
        let _ = open_state(&dir);
        assert!(reset_chunk_checkpoints_stuck(&CommandState::of(&config_path)).is_ok());
    }

    #[test]
    fn reset_chunk_checkpoints_stuck_clears_matching_exports_only() {
        let (dir, config_path) = setup_dir();
        write_two_export_config(&config_path);
        let state = open_state(&dir);
        state
            .chunk_runs()
            .create_chunk_run("r_tx", "transactions", "plan", 3)
            .unwrap();
        state
            .chunk_runs()
            .create_chunk_run("r_g", "ghost", "plan", 3)
            .unwrap();
        drop(state);

        reset_chunk_checkpoints_stuck(&CommandState::of(&config_path)).unwrap();

        let state = StateStore::open(&config_path).unwrap();
        assert!(
            state
                .chunk_runs()
                .find_in_progress_chunk_run("transactions")
                .unwrap()
                .is_none()
        );
        assert!(
            state
                .chunk_runs()
                .find_in_progress_chunk_run("ghost")
                .unwrap()
                .is_some()
        );
        assert_eq!(
            state
                .chunk_runs()
                .reset_chunk_checkpoint("ghost", "pg/a")
                .unwrap(),
            1,
            "cleanup ghost row"
        );
    }

    #[test]
    fn reset_chunk_checkpoints_stuck_skips_when_only_unknown_exports_stuck() {
        let (dir, config_path) = setup_dir();
        write_single_export_config(&config_path);
        let state = open_state(&dir);
        state
            .chunk_runs()
            .create_chunk_run("r_g", "ghost", "plan", 3)
            .unwrap();
        drop(state);

        reset_chunk_checkpoints_stuck(&CommandState::of(&config_path)).unwrap();

        let state = StateStore::open(&config_path).unwrap();
        assert!(
            state
                .chunk_runs()
                .find_in_progress_chunk_run("ghost")
                .unwrap()
                .is_some()
        );
        assert_eq!(
            state
                .chunk_runs()
                .reset_chunk_checkpoint("ghost", "pg/a")
                .unwrap(),
            1
        );
    }

    /// While a live run holds the export's run lease every reset is refused under its code and removes nothing, twice over.
    #[test]
    fn every_reset_is_refused_while_the_exports_run_lease_is_held() {
        let (dir, config_path) = setup_dir();
        let run = open_state(&dir);
        run.chunk_runs()
            .create_chunk_run("r_tx", "transactions", "plan", 3)
            .unwrap();
        let source = crate::config::Config::load(&config_path)
            .unwrap()
            .source
            .state_key();
        assert!(!source.is_empty(), "the fixture config names a source");
        let key = crate::state::ProgressKey {
            export_name: "transactions".into(),
            source: source.clone(),
            superseded_source: None,
            stream: String::new(),
            schema: String::new(),
            population: String::new(),
            column: Some("updated_at".into()),
            landing: Default::default(),
            mode: "keyset",
            continues_high_water: true,
            resumable: true,
            shape: Default::default(),
        };
        run.cursors()
            .update_with_column(&key, "2026-09-01")
            .unwrap();
        let elsewhere = crate::state::ProgressKey {
            source: "postgres://another.host:5432/db".into(),
            ..key.clone()
        };
        run.cursors()
            .update_with_column(&elsewhere, "2026-08-01")
            .unwrap();
        let held = crate::pipeline::chunked::try_run_lease(&run, "transactions", &key.source)
            .unwrap()
            .expect("the live run's lease");

        run.runs()
            .begin_run_under_lease("r_tx", "transactions", &source, "out", "2026-09-01")
            .unwrap();
        run.progression()
            .record_committed_chunked("transactions", &source, 4, "r_tx")
            .unwrap();
        let committed = || {
            let held = run.progression().get_progression("transactions", &source);
            held.unwrap().committed.is_some()
        };

        for cycle in 0..2 {
            for refused in [
                reset_state(&CommandState::of(&config_path), "transactions"),
                reset_chunk_checkpoint(&CommandState::of(&config_path), "transactions"),
                finish_run(&CommandState::of(&config_path), "r_tx").map(|_| ()),
            ] {
                let err = refused.expect_err("a reset against a live run");
                assert_eq!(
                    crate::error::error_code(&err),
                    Some("RIVET_STATE_RUN_IN_PROGRESS"),
                    "cycle {cycle}: {err:#}"
                );
            }
            reset_chunk_checkpoints_stuck(&CommandState::of(&config_path)).unwrap();
            assert!(
                run.chunk_runs()
                    .find_in_progress_chunk_run("transactions")
                    .unwrap()
                    .is_some(),
                "cycle {cycle}: the live run keeps its chunk run"
            );
            assert_eq!(
                run.cursors().list_all().unwrap().len(),
                2,
                "cycle {cycle}: the live run keeps its cursor row"
            );
            assert!(
                committed(),
                "cycle {cycle}: the live run keeps its boundary"
            );
        }

        drop(held);
        use crate::state::FinishOutcome;
        assert_eq!(
            finish_run(&CommandState::of(&config_path), "r_tx").unwrap(),
            FinishOutcome::Stamped
        );
        let taken = crate::pipeline::chunked::try_run_lease(&run, "transactions", &source);
        assert_eq!(
            finish_run(&CommandState::of(&config_path), "r_tx").unwrap(),
            FinishOutcome::AlreadyTerminal("interrupted".into()),
            "a closed run is told as closed while another one holds the lease"
        );
        drop(taken);
        reset_chunk_checkpoints_stuck(&CommandState::of(&config_path)).unwrap();
        assert!(!committed(), "the boundary goes with the checkpoint");
        assert!(
            run.chunk_runs()
                .find_in_progress_chunk_run("transactions")
                .unwrap()
                .is_none(),
            "a chunk run nobody holds is stuck, and is cleared"
        );
        for cycle in 0..2 {
            reset_state(&CommandState::of(&config_path), "transactions").unwrap();
            let own = run.cursors().get("transactions", &source).unwrap();
            assert_eq!(own.last_cursor_value, None, "cycle {cycle}: its own cursor");
            let other = run
                .cursors()
                .get("transactions", &elsewhere.source)
                .unwrap();
            assert_eq!(
                other.last_cursor_value.as_deref(),
                Some("2026-08-01"),
                "P-19 cycle {cycle}: a same-named export of another source keeps its cursor"
            );
        }
        run.chunk_runs()
            .create_chunk_run("r_tx2", "transactions", "plan", 3)
            .unwrap();
        reset_chunk_checkpoint(&CommandState::of(&config_path), "transactions").unwrap();
        assert!(
            run.chunk_runs()
                .find_in_progress_chunk_run("transactions")
                .unwrap()
                .is_none()
        );
    }

    const OTHER_SOURCE: &str = "postgres://other.host:5432/db";

    fn write_reset_config(config_path: &str, url_line: &str) {
        std::fs::write(
            config_path,
            format!(
                "source:\n  type: postgres\n  {url_line}\nexports:\n  - name: orders\n    \
                 query: \"SELECT 1\"\n    mode: full\n    format: parquet\n    destination:\n      \
                 type: local\n      path: ./out\n"
            ),
        )
        .unwrap();
    }

    fn chunk_rows(dir: &tempfile::TempDir, sql: &str) -> Vec<String> {
        let c = rusqlite::Connection::open(dir.path().join(".rivet_state.db")).unwrap();
        let mut q = c.prepare(sql).unwrap();
        q.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    }

    fn open_run(state: &StateStore, run: &str, source: &str) {
        let key = crate::state::ProgressKey::chunked("orders", source);
        state
            .chunk_runs()
            .open_chunk_run(&key, run, "plan", 3, &[(1, 10)])
            .unwrap();
    }

    const RESPELLED_OWN: &str = "postgres://localhost/testdb";
    const ANCHORS: &str = "SELECT prefix || '=' || resume_run_id FROM export_state \
         WHERE export_name = 'orders' AND resume_run_id IS NOT NULL ORDER BY prefix";
    const RUNS: &str = "SELECT run_id FROM chunk_run ORDER BY run_id";
    const TASKS: &str = "SELECT run_id FROM chunk_task ORDER BY run_id";

    #[test]
    fn reset_chunks_removes_only_the_checkpoint_of_its_own_source() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        let own = Config::load(&config_path).unwrap().source.state_key();
        open_run(&state, "r_own", &own);
        open_run(&state, "r_other", OTHER_SOURCE);
        drop(state);

        reset_chunk_checkpoint(&CommandState::of(&config_path), "orders").unwrap();

        assert_eq!(chunk_rows(&dir, RUNS), ["r_other"]);
        assert_eq!(chunk_rows(&dir, TASKS), ["r_other"]);
        let state = open_state(&dir);
        assert_eq!(
            state
                .cursors()
                .get_resume_run_id("orders", OTHER_SOURCE)
                .unwrap(),
            Some("r_other".to_string()),
            "the other source keeps its resume anchor"
        );
        assert_eq!(
            state.cursors().get_resume_run_id("orders", &own).unwrap(),
            None
        );
    }

    #[test]
    fn stuck_checkpoints_removes_only_the_checkpoint_of_its_own_source() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        open_run(&state, "r_other", OTHER_SOURCE);
        drop(state);

        reset_chunk_checkpoints_stuck(&CommandState::of(&config_path)).unwrap();

        assert_eq!(chunk_rows(&dir, RUNS), ["r_other"]);
        assert_eq!(chunk_rows(&dir, TASKS), ["r_other"]);
    }

    #[test]
    fn reset_chunks_refuses_a_source_that_does_not_resolve_and_removes_nothing() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        open_run(&state, "r_other", OTHER_SOURCE);
        drop(state);
        write_reset_config(&config_path, "url_env: RIVET_RESET_CHUNKS_UNSET_URL");

        for refused in [
            reset_chunk_checkpoint(&CommandState::of(&config_path), "orders"),
            reset_chunk_checkpoints_stuck(&CommandState::of(&config_path)),
        ] {
            let err = refused.expect_err("an unresolved source");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_CONFIG_SECRET_UNSET")
            );
            assert!(
                format!("{err:#}").contains("the source did not resolve — nothing was removed"),
                "{err:#}"
            );
        }
        assert_eq!(chunk_rows(&dir, RUNS), ["r_other"]);
        assert_eq!(chunk_rows(&dir, TASKS), ["r_other"]);
    }

    #[test]
    fn reset_chunks_still_removes_a_run_that_recorded_no_source_and_a_respelled_one() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        state
            .chunk_runs()
            .create_chunk_run("r_legacy", "orders", "plan", 3)
            .unwrap();
        open_run(&state, "r_other", OTHER_SOURCE);
        drop(state);
        reset_chunk_checkpoint(&CommandState::of(&config_path), "orders").unwrap();
        assert_eq!(chunk_rows(&dir, RUNS), ["r_other"]);

        let state = open_state(&dir);
        open_run(&state, "r_respelled", RESPELLED_OWN);
        drop(state);
        reset_chunk_checkpoints_stuck(&CommandState::of(&config_path)).unwrap();
        assert_eq!(chunk_rows(&dir, RUNS), ["r_other"]);
        assert_eq!(
            chunk_rows(&dir, ANCHORS),
            [format!("{OTHER_SOURCE}=r_other")]
        );

        let state = open_state(&dir);
        open_run(&state, "r_respelled2", RESPELLED_OWN);
        drop(state);
        reset_chunk_checkpoint(&CommandState::of(&config_path), "orders").unwrap();
        assert_eq!(chunk_rows(&dir, RUNS), ["r_other"]);
        assert_eq!(
            chunk_rows(&dir, ANCHORS),
            [format!("{OTHER_SOURCE}=r_other")]
        );
        let own = Config::load(&config_path).unwrap().source.state_key();
        assert_eq!(
            open_state(&dir)
                .cursors()
                .get_resume_run_id("orders", &own)
                .unwrap(),
            None
        );

        let state = open_state(&dir);
        open_run(&state, "r_own", &own);
        open_run(&state, "r_respelled3", RESPELLED_OWN);
        drop(state);
        reset_chunk_checkpoint(&CommandState::of(&config_path), "orders").unwrap();
        assert_eq!(chunk_rows(&dir, RUNS), ["r_other"]);
        assert_eq!(
            chunk_rows(&dir, ANCHORS),
            [format!("{OTHER_SOURCE}=r_other")]
        );
    }

    #[test]
    fn show_progression_empty_returns_ok() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        assert!(show_progression(&CommandState::of(&config_path), None).is_ok());
    }

    #[test]
    fn show_progression_with_incremental_boundary_returns_ok() {
        let (dir, config_path) = setup_dir();
        let state = open_state(&dir);
        state
            .progression()
            .record_committed_incremental("orders", "", "2025-06-01", "run_001")
            .unwrap();
        drop(state);
        assert!(show_progression(&CommandState::of(&config_path), Some("orders")).is_ok());
    }

    #[test]
    fn show_chunk_checkpoint_no_data_returns_ok() {
        let (dir, config_path) = setup_dir();
        let _ = open_state(&dir);
        assert!(show_chunk_checkpoint(&CommandState::of(&config_path), "orders", false).is_ok());
    }

    /// A CDC baseline leg (`<stream>__snapshot_<table>`) resolves to its declared parent stream.
    #[test]
    fn a_snapshot_leg_resolves_to_its_declared_stream() {
        let cfg = Config::from_yaml(
            "source:\n  type: postgres\n  url: postgresql://localhost/db\nexports:\n\
             \x20 - name: orders\n    table: orders\n    mode: full\n    format: parquet\n\
             \x20   destination: { type: local, path: ./out }\n",
        )
        .unwrap();
        assert!(export_is_declared(&cfg, "orders"));
        assert!(export_is_declared(&cfg, "orders__snapshot_orders"));
        assert!(!export_is_declared(&cfg, "ordrs"));
    }

    /// The chunk-checkpoint refusals print `reset-chunks -e <plan.export_name>`.
    #[test]
    fn reset_chunks_accepts_split_unit_and_partition_child_names() {
        let (dir, config_path) = setup_dir();
        std::fs::write(
            &config_path,
            "source:\n  type: postgres\n  url: postgresql://localhost/db\nexports:\n\
             \x20 - name: orders\n    table: orders\n    mode: full\n    format: parquet\n\
             \x20   destination: { type: local, path: ./out }\n\
             \x20 - name: events\n    table: events\n    mode: full\n    partition_by: created_at\n\
             \x20   format: parquet\n    destination: { type: local, path: './out/{partition}' }\n",
        )
        .unwrap();
        let state = open_state(&dir);
        state
            .chunk_runs()
            .create_chunk_run("r1", "orders#3", "h", 3)
            .unwrap();
        state
            .chunk_runs()
            .create_chunk_run("r2", "events__2023-01-01", "h", 3)
            .unwrap();
        drop(state);

        reset_chunk_checkpoint(&CommandState::of(&config_path), "orders#3").unwrap();
        reset_chunk_checkpoints_stuck(&CommandState::of(&config_path)).unwrap();

        let state = StateStore::open(&config_path).unwrap();
        assert!(
            state
                .chunk_runs()
                .find_in_progress_chunk_run("orders#3")
                .unwrap()
                .is_none()
        );
        assert!(
            state
                .chunk_runs()
                .find_in_progress_chunk_run("events__2023-01-01")
                .unwrap()
                .is_none()
        );
        let cfg = Config::load(&config_path).unwrap();
        assert!(!export_is_declared(&cfg, "orders#x"));
        assert!(!export_is_declared(&cfg, "orders__2023-01-01"));
        assert!(!export_is_declared(&cfg, "events__"));
    }

    #[test]
    fn an_unknown_export_and_a_foreign_run_id_are_refused_by_code() {
        let (_dir, config_path) = setup_dir();
        let config = require_config(&config_path).unwrap();
        let err = require_known_export(&config, &config_path, "nope").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_EXPORT_UNKNOWN", 1);

        let state = StateStore::open(&config_path).unwrap();
        state
            .journals()
            .store_journal(&RunJournal::new("orders_r1", "orders"))
            .unwrap();
        let err = show_journal(
            &CommandState::of(&config_path),
            "transactions",
            5,
            Some("orders_r1"),
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_RUN_ID_EXPORT_MISMATCH", 1);
    }
}

//! The stop for a loaded table whose column is of another type than the load writes, where one column cannot take both.

use crate::error::Result;
use crate::load::missing_tables::remedy;
use crate::load::plan::{LoadMode, LoadPlan};
use crate::load::renamed::Renames;
use crate::load::{HeldType, TargetLoader, before_write, refused};
use crate::types::target::{TargetColumnSpec, TypeClash};

/// A column a loaded table holds in a type that clashes with the one the load writes.
struct Clashing<'a> {
    held: HeldType,
    spec: &'a TargetColumnSpec,
    clash: TypeClash,
}

/// The tables whose columns this load adds rows to, or replaces.
fn tables_written(loader: &dyn TargetLoader, plan: &LoadPlan) -> Vec<String> {
    let mut names = Vec::new();
    if plan.mode != LoadMode::Full {
        names.push(format!("{}__changes", plan.table));
        names.extend(loader.warehouse().scratch_tables(&plan.table, plan.mode));
    }
    names.push(plan.table.clone());
    names
}

/// The first column of the loaded tables that clashes with what `specs` write.
fn first_clash<'a>(
    loader: &dyn TargetLoader,
    plan: &LoadPlan,
    specs: &'a [TargetColumnSpec],
    renames: &Renames,
) -> Result<Option<Clashing<'a>>> {
    let held = loader.held_types(&tables_written(loader, plan))?;
    Ok(held.into_iter().find_map(|held| {
        let name = renames.name_of_loaded(&held.column);
        let spec = specs
            .iter()
            .find(|s| s.column_name.eq_ignore_ascii_case(&name))?;
        let clash = spec.target_type.clash(&held.held)?;
        Some(Clashing { held, spec, clash })
    }))
}

/// The `columns:` key of `column`, under its table where the export captures several.
pub(crate) fn declared_key(plan: &LoadPlan, column: &str) -> String {
    match plan.unit.as_deref().and_then(|u| u.rsplit('.').next()) {
        Some(table) => format!("{table}.{column}"),
        None => column.to_string(),
    }
}

/// How to load on into the table as it is, and what a new table gains; empty where `columns:` cannot say it.
fn keep_as_it_is(plan: &LoadPlan, found: &Clashing<'_>) -> String {
    let (key, export) = (
        declared_key(plan, &found.spec.column_name),
        &plan.export_name,
    );
    match found.clash {
        TypeClash::TextIntoJson if found.spec.target_type.is_array() => String::new(),
        TypeClash::TextIntoJson => format!(
            "To keep the table as it is, where long numbers are rounded, declare `{key}: json` \
             under `columns:` of export `{export}` and load again. "
        ),
        TypeClash::JsonIntoText => format!(
            "To keep the table as it is, every digit included, take `{key}: json` out of \
             `columns:` of export `{export}` and load again. "
        ),
        TypeClash::PlainIntoNested => format!(
            "To keep the table as it is, which can hold a NULL element, take `{key}: list` out \
             of `columns:` of export `{export}` and deliver the whole table again as below. "
        ),
        TypeClash::NestedIntoPlain => format!(
            "To keep the table as it is, declare `{key}: list` under `columns:` of export \
             `{export}` and deliver the whole table again as below. "
        ),
    }
}

/// The refusal text: both types and the ways on.
fn clash_refusal(loader: &dyn TargetLoader, plan: &LoadPlan, found: &Clashing<'_>) -> String {
    let table = loader.fqtn(&plan.table);
    format!(
        "column `{column}` of `{held_in}` is {is}, and this load writes it as {writes}: one column \
         cannot hold both. Nothing was written. {keep}To have the column as {writes}, drop \
         `{table}__changes` and `{table}` where they exist, and deliver the whole table again: \
         {again}",
        column = found.spec.column_name,
        held_in = loader.fqtn(&found.held.table),
        is = found.held.held,
        writes = found.spec.target_type,
        keep = keep_as_it_is(plan, found),
        again = remedy(plan.mode, &plan.export_name),
    )
}

/// Refuse to add rows to a table that holds a column in a clashing type; a whole-table load replaces the column and says so.
pub(crate) fn refuse_held_clash(
    loader: &dyn TargetLoader,
    plan: &LoadPlan,
    specs: &[TargetColumnSpec],
    renames: &Renames,
) -> Result<()> {
    if seeded!("load-mixes-json-and-text", true, false) {
        return Ok(());
    }
    let Some(found) = before_write(first_clash(loader, plan, specs, renames))? else {
        return Ok(());
    };
    if plan.mode == LoadMode::Full {
        eprintln!(
            "  note: column `{}` of `{}` was {} and becomes {} with this load",
            found.spec.column_name,
            loader.fqtn(&plan.table),
            found.held.held,
            found.spec.target_type
        );
        return Ok(());
    }
    Err(refused(
        crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
        clash_refusal(loader, plan, &found),
    ))
}

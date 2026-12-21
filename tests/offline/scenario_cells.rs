//! The generated wrapper cells of the scenario matrices: one test per cell whose body is a fn of tests/scenarios.

// @generated begin: RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

use rivet::config::SourceType;
use rivet_scenarios::attr::{Column, Scenario};

#[test]
fn a_mode_the_engine_does_not_carry_is_refused_by_its_code_on_postgres() {
    Scenario::ModeRefusedByItsCode.run_cell(Some(Column::Source(SourceType::Postgres)));
}

#[test]
fn a_mode_the_engine_does_not_carry_is_refused_by_its_code_on_mysql() {
    Scenario::ModeRefusedByItsCode.run_cell(Some(Column::Source(SourceType::Mysql)));
}

#[test]
fn a_mode_the_engine_does_not_carry_is_refused_by_its_code_on_mssql() {
    Scenario::ModeRefusedByItsCode.run_cell(Some(Column::Source(SourceType::Mssql)));
}

#[test]
fn a_mode_the_engine_does_not_carry_is_refused_by_its_code_on_oracle() {
    Scenario::ModeRefusedByItsCode.run_cell(Some(Column::Source(SourceType::Oracle)));
}

#[test]
fn a_mode_the_engine_does_not_carry_is_refused_by_its_code_on_mongo() {
    Scenario::ModeRefusedByItsCode.run_cell(Some(Column::Source(SourceType::Mongo)));
}

// @generated end

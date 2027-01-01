"""A fix cell must fail on the previous release.

A live cell that a `fix` commit added or edited, and that passes on the release
WITHOUT the fix, does not see the defect it was written for: it would have been
green before the fix and it will be green after a regression.

The set is derived, never listed: every `fix…` commit since the baseline's tag
(the tag is the downloaded binary's own `--version`) that touches `src/`, and in
it every `#[test]` of `tests/live/` whose text is new or changed. A pull request is one commit however it was
merged: a squash, or a merge commit read against its first parent and named by the title in its body, whose branch
commits then count no more on their own. Each is run
through the downloaded previous-release binary (`RIVET_BIN_OVERRIDE`) and must
FAIL there. One that passes is a VACUOUS FIX CELL and fails the stage, unless
GREEN_ON_PREV names it with a reason. `open_defect_*` cells are known_red's.

The cells run on the SQLite state only: the previous binary must neither migrate
nor be refused by the gate's Postgres state. A cell that needs one self-skips
there; it then runs once more with that state and a `rivet` that only fails. Green there, it never starts the binary,
so no release can turn it red: it is no fix cell and its commit needs another. Red there, it runs on the previous
release over an empty state database made for it; where none can be made, it stays SKIP with its reason.

A `fix` commit touching `src/` that credits no live cell (its test is a lib test, or the cell changed only
through a helper) proves nothing on the previous release: it is NOT PROVEN and fails the stage unless NO_LIVE_CELL
names the test that sees its defect, with a dated reason; that row is a SKIP, never a PASS.
A selection on the command line that matches no fix cell fails, naming what it did not match.

A test that names its fix in its docstring, `Fix cell of #1935.`, is a cell of the commit that landed that pull
request, whenever the test was written. The docstring is the test's own or that of the shared body it calls directly;
`Fix cell of #1959 (mysql, oracle).` keeps the tests of those engines; of a `state_cells!` pair the SQLite one is the
cell. A number that no commit carries, or a marker no test comes from, fails the derivation. A cell credited only by
its marker that skips itself proves nothing: its commit stays NOT PROVEN.

A fix commit that rewrote many cells mechanically (a port-env rename) credits
every body it changed; FIX_SCOPE names, per commit, the one pattern of cells that
commit is the fix for. A cell that fails on the previous release only because its
stand was down (a `RIVET-STAND-DOWN` panic, or the stand watchdog's
verdict over its run) is NOT PROVEN: INFRA, so the gate is NOT GRADED; bring the stand up and run it again.

Each ledger entry is keyed by its fix commit. When the baseline moves to the next release the tag moves with it:
the set starts again from the fixes made after that release, and an entry whose commit is in the new tag's history
is inert (its fix shipped), never red. An entry whose commit is after the tag but touches nothing is STALE.

    RIVET_PREV_RELEASE_BIN=<old rivet> python3 -m dev.release_oracle.fix_cells [cell ...]
    python3 -m dev.release_oracle.fix_cells --self-test
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

from dev.pytools.workspace import is_product, product_src

from . import stand_health
from .core import HOSTED, ROOT, Ledger, SkipCause, isolate_state_db, run

__all__ = ["verify_fix_cells", "GREEN_ON_PREV", "FIX_SCOPE", "NO_LIVE_CELL"]

SCEN = "fix_cells"
V = TypeVar("V")
GIT = "/usr/bin/git" if Path("/usr/bin/git").exists() else "git"
FIX = re.compile(r"fix[(:!]")
SQUASHED = re.compile(r"\(#(\d+)\)$")
MERGED = re.compile(r"Merge pull request #(\d+) from ")
TEST = re.compile(r"^#\[test\]\n(?:#\[[^\n]*\n)*(?:pub )?fn (\w+)\(\) \{\n(.*?)^\}", re.M | re.S)
MARK = re.compile(r"Fix cell of ((?:#\d+(?:, )?)+)(?: \(([a-z, ]+)\))?\.")
DOCUMENTED = re.compile(r"((?:^///[^\n]*\n)+)(?:^#\[[^\n]*\n)*(?:pub(?:\([^)]*\))? )?fn (\w+)\(", re.M)
STATE_FN = re.compile(r"^fn (\w+)\(state: &StateCell\) \{\n(.*?)^\}", re.M | re.S)
#: Fix cell allowed to pass on the previous release → (its fix commit, reason). Shrink-only.
GREEN_ON_PREV: dict[str, tuple[str, str]] = {  # ratchet-pin: fix-cells-green-on-previous-release (review 2027-02-01) strings
    "a_bounded_scalar_read_is_cancelled_at_its_budget_mysql": (
        "a94c9b19",
        "2026-11-25: in-process lib cell, never runs the baseline binary (MysqlSource::connect); closes when the baseline moves past 0.33.0",
    ),
    "a_bounded_scalar_read_is_cancelled_at_its_budget_postgres": (
        "a94c9b19",
        "2026-11-25: in-process lib cell, never runs the baseline binary (PostgresSource::connect); the binary-run postgres cells of #1073 are red on 0.33.0; closes when the baseline moves past 0.33.0",
    ),
    "a_sampler_under_the_statement_timeout_keeps_its_run_mysql": (
        "a94c9b19",
        "2026-11-25: control: every id once under the budget, green before and after the fix by design; closes when the baseline moves past 0.33.0",
    ),
    "a_seek_sampler_under_the_statement_timeout_keeps_its_run_postgres": (
        "a94c9b19",
        "2026-11-25: control: every id once under the budget, green before and after the fix by design; the cancel cells of #1073 are red on 0.33.0; closes when the baseline moves past 0.33.0",
    ),
    "a_sub_microsecond_key_is_refused_into_clickhouse_oracle": (
        "f6c8d093",
        "2026-11-25: the fix edits only the helper's argument; the table export already refused on 0.33.0 and the query export cell of #1081 is red there; closes when the baseline moves past 0.33.0",
    ),
    "an_integer_column_declared_float_is_delivered_with_its_values_oracle": (
        "bd36fb3d",
        "2026-11-25: expectation edit, float4 to float8 in the declaration; float8 was read correctly on 0.33.0; closes when the baseline moves past 0.33.0",
    ),
    "every_override_decoder_round_trips_against_oracles_rendering": (
        "bd36fb3d",
        "2026-11-25: expectation edit, N_F4 graded as float64; the cell passes on 0.33.0; closes when the baseline moves past 0.33.0",
    ),
    "text_and_decimal_under_a_float_or_int_override_read_as_before_mysql": (
        "bd36fb3d",
        "2026-11-25: expectation edit: the fixture drops the unparsable text and float4 becomes float8; the cell passes on 0.33.0; closes when the baseline moves past 0.33.0",
    ),
    "zero_and_one_under_a_bool_override_are_delivered_as_flags_mysql": (
        "64312e43",
        "2026-11-25: control: the batch read of 0 and 1 as flags is the behaviour the stream fix (#995) matches; the non-flag refusal cells are red on 0.33.0; closes when the baseline moves past 0.33.0",
    ),
    "parallel_keyset_midrange_error_counts_pre_failure_page_parts_postgres": (
        "b9a515e6",
        "2026-11-25: the fix adds ANALYZE to the fixture only; the sampler cells of #1062 are red on 0.33.0; closes when the baseline moves past 0.33.0",
    ),
    "a_datetime2_7_key_under_the_timestamp_ns_override_delivers_the_seeded_ids_once_mssql": (
        "7bdbad7d",
        "2026-12-04: control: 0.33.0 already delivered this key at nanoseconds under the timestamp_ns override; the default-precision cells of #1083 are red there; closes when the baseline moves past 0.33.0",
    ),
    "a_sub_microsecond_key_is_refused_into_clickhouse_mssql": (
        "7bdbad7d",
        "2026-12-04: control: the declared microsecond landing keeps the refusal 0.33.0 gave by default; the undeclared cells of #1083 are red there; closes when the baseline moves past 0.33.0",
    ),
    "keyset_over_an_mssql_datetime2_7_key_declared_timestamp_is_refused_before_any_read": (
        "7bdbad7d",
        "2026-12-04: control: the declared microsecond landing keeps the refusal 0.33.0 gave by default; the delivery cells of #1083 are red there; closes when the baseline moves past 0.33.0",
    ),
    "parallel_keyset_incremental_on_an_mssql_datetime2_7_key_declared_timestamp_is_refused": (
        "7bdbad7d",
        "2026-12-04: control: the declared microsecond landing keeps the refusal 0.33.0 gave without the override; the delivery cells of #1083 are red there; closes when the baseline moves past 0.33.0",
    ),
    "zero_and_one_under_a_bool_override_are_delivered_as_flags_in_cdc_mysql": (
        "64312e43",
        "2026-12-04: control: 0.33.0 already streamed 0 and 1 as flags; the non-flag refusal cells of #995 are red there; closes when the baseline moves past 0.33.0",
    ),
    "a_bare_numeric_under_a_text_override_keeps_its_display_scale_postgres": (
        "bb1a97e7",
        "2026-12-27: fixture edit: the table is made by a helper; the decimal cells of #1846 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_bare_table_name_is_planned_as_the_login_reads_it_oracle": (
        "b5c69aee",
        "2026-12-27: control: Oracle asked CURRENT_SCHEMA already; the PostgreSQL and SQL Server cells of #1845 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_cdc_column_replaced_after_the_write_never_takes_its_value_mongo": (
        "515fda90",
        "2026-12-27: control: a document names its own fields; the PostgreSQL and MySQL cells of #1771 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_cdc_column_replaced_after_the_write_never_takes_its_value_mssql": (
        "515fda90",
        "2026-12-27: control: 0.34.0 refuses it already on SQL Server; the PostgreSQL and MySQL cells of #1771 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_cdc_column_replaced_after_the_write_never_takes_its_value_oracle": (
        "515fda90",
        "2026-12-27: control: 0.34.0 refuses it already on Oracle; the PostgreSQL and MySQL cells of #1771 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_cdc_insert_whose_every_answer_is_lost_fails_after_five_attempts": (
        "664086ee",
        "2026-12-27: fixture edit: the declared leftovers moved into a helper; the missing-part cells of #1770 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_cdc_run_under_column_grants_delivers_no_hidden_value_mongo": (
        "37af50f6",
        "2026-12-27: control: `check --strict` of a stream passed already; the batch cell of a view account of #1940 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_column_grant_account_reads_only_its_columns_in_every_batch_mode_mysql": (
        "37af50f6",
        "2026-12-27: control: MySQL reads its own columns already; the MongoDB cell of #1940 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_column_grant_login_reads_only_its_columns_in_every_batch_mode_mssql": (
        "37af50f6",
        "2026-12-27: control: SQL Server reads its own columns already; the MongoDB cell of #1940 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_column_retyped_or_added_with_a_default_is_refused_naming_the_table_and_the_remedy_mysql": (
        "5fb718d3",
        "2026-12-27: control: these statements stay a refusal; the read-past cells of #1853 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_column_retyped_while_a_run_is_open_lands_as_written_mongo": (
        "515fda90",
        "2026-12-27: control: a document carries its own types; the cells of the other engines of #1771 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_column_retyped_while_a_run_is_open_lands_as_written_oracle": (
        "515fda90",
        "2026-12-27: control: 0.34.0 refuses it already on Oracle; the cells of the other engines of #1771 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_corrupted_part_fails_validate_on_the_value_checksum": (
        "5a4f8fe8",
        "2026-12-27: control of the value checksum: the fixture clears the fingerprint #1851 compares first; the changed-bytes cells of #1851 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_drifted_keyset_run_refused_after_its_data_records_the_observed_fingerprint_and_form_b": (
        "53a066e8",
        "2026-12-27: control: the cell was rewritten to stop after its data; 0.34.0 records both already; the drift cells of #1950 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_full_load_insert_whose_answer_is_lost_is_not_resent": (
        "664086ee",
        "2026-12-27: fixture edit: the declared leftovers moved into a helper; the missing-part cells of #1770 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_full_load_replaces_a_fixed_string_uuid_table_with_the_native_column": (
        "3b9ad3d9",
        "2026-12-27: fixture edit: the table is made by a helper; the replicated-database cells of #1803 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_hidden_cursor_or_chunk_column_is_refused_by_code_before_the_read_mssql": (
        "ad6634f3",
        "2026-12-27: fixture edit: the SQL Server body moved into a shared one; the code of its refusal is that of 0.34.0; closes when the baseline moves past 0.34.0",
    ),
    "a_joined_decimal_loads_into_clickhouse_with_every_digit_mysql": (
        "53a066e8",
        "2026-12-27: control: MySQL sends the scale of a computed decimal; the SQL Server cell of #1950 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_joined_decimal_loads_into_clickhouse_with_every_digit_oracle": (
        "53a066e8",
        "2026-12-27: control: Oracle sends the scale of a computed decimal; the SQL Server cell of #1950 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_materialized_view_on_the_change_log_does_not_break_the_count": (
        "3b9ad3d9",
        "2026-12-27: fixture edit: the table is made by a helper; the replicated-database cells of #1803 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_mysql_null_literal_read_in_chunks_is_admitted_by_check_and_delivered": (
        "55cb9f59",
        "2026-12-27: control: a derived table types the literal, so nothing is refused before or after #1905; the refusal cell is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_mysql_cdc_run_opens_a_fixed_number_of_source_connections": (
        "0792a52f",
        "2026-12-28: #1994 the connection per table came with #1793, after 0.34.0; the cell is green on 0.34.0; closes when the baseline moves past 0.34.0",
    ),
    "a_postgres_stored_generated_column_loads_as_the_source_has_it": (
        "de953b43",
        "2026-12-27: #1920 the NULL values came with #1798, after 0.34.0, so no cell of it can be red there; closes when the baseline moves past 0.34.0",
    ),
    "a_range_refusal_claims_nothing_so_a_table_made_after_it_stays_foreign": (
        "3b9ad3d9",
        "2026-12-27: fixture edit: the table is made by a helper; the replicated-database cells of #1803 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_run_by_key_paused_after_its_first_file_delivers_each_once_mssql": (
        "53267002",
        "2026-12-27: control: the SQL Server driver repeats a read a signal broke off; the Oracle cell of #1942 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_run_by_key_paused_after_its_first_file_delivers_each_once_mysql": (
        "53267002",
        "2026-12-27: control: the MySQL driver repeats a read a signal broke off; the Oracle cell of #1942 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_run_by_key_paused_after_its_first_file_delivers_each_once_postgres": (
        "53267002",
        "2026-12-27: control: the PostgreSQL driver repeats a read a signal broke off; the Oracle cell of #1942 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_run_paused_while_it_waits_for_rows_delivers_each_once_mongo": (
        "53267002",
        "2026-12-27: control: the MongoDB driver repeats a read a signal broke off; the Oracle cell of #1942 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_run_paused_while_it_waits_for_rows_delivers_each_once_mssql": (
        "53267002",
        "2026-12-27: control: the SQL Server driver repeats a read a signal broke off; the Oracle cell of #1942 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_run_paused_while_it_waits_for_rows_delivers_each_once_mysql": (
        "53267002",
        "2026-12-27: control: the MySQL driver repeats a read a signal broke off; the Oracle cell of #1942 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_run_paused_while_it_waits_for_rows_delivers_each_once_postgres": (
        "53267002",
        "2026-12-27: control: the PostgreSQL driver repeats a read a signal broke off; the Oracle cell of #1942 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_source_dropped_since_the_last_run_is_refused_by_every_command_mssql": (
        "53a066e8",
        "2026-12-27: control: 0.34.0 gives one code on SQL Server, the split between the commands came later; the MongoDB cell of #1950 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_source_dropped_since_the_last_run_is_refused_by_every_command_mysql": (
        "53a066e8",
        "2026-12-27: control: 0.34.0 gives one code on MySQL, the split between the commands came later; the MongoDB cell of #1950 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_source_dropped_since_the_last_run_is_refused_by_every_command_oracle": (
        "53a066e8",
        "2026-12-27: control: 0.34.0 gives one code on Oracle, the split between the commands came later; the MongoDB cell of #1950 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_source_dropped_since_the_last_run_is_refused_by_every_command_postgres": (
        "53a066e8",
        "2026-12-27: control: 0.34.0 gives one code on PostgreSQL, the split between the commands came later; the MongoDB cell of #1950 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_split_export_of_an_unchanged_table_reads_no_drift_mysql": (
        "6c4b0168",
        "2026-12-27: control: MySQL sends precision and scale through a wrapped query; the PostgreSQL and SQL Server cells of #1963 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_split_export_of_an_unchanged_table_reads_no_drift_oracle": (
        "6c4b0168",
        "2026-12-27: control: Oracle sends precision and scale through a wrapped query; the PostgreSQL and SQL Server cells of #1963 are red there; closes when the baseline moves past 0.34.0",
    ),
    "a_stream_over_an_underscored_column_is_delivered_mssql": (
        "c8bd8ee2",
        "2026-12-27: control: SQL Server does not fold the name; the Oracle cell of #1862 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_stream_over_an_underscored_column_is_delivered_mysql": (
        "c8bd8ee2",
        "2026-12-27: control: MySQL does not fold the name; the Oracle cell of #1862 is red there; closes when the baseline moves past 0.34.0",
    ),
    "a_value_written_before_a_type_change_lands_as_written_mongo": (
        "515fda90",
        "2026-12-27: control: a document carries its own types; the MySQL cell of #1771 is red there; closes when the baseline moves past 0.34.0",
    ),
    "an_added_column_the_server_fills_reaches_the_earlier_rows_mongo": (
        "4349b816",
        "2026-12-27: control: MongoDB logs the change; the PostgreSQL, MySQL and Oracle cells of #1907 are red there; closes when the baseline moves past 0.34.0",
    ),
    "an_interrupted_run_login_picks_another_schema_mysql": (
        "1a1f1427",
        "2026-12-27: control: the database of a bare name is in the MySQL URL; the cells of the other SQL engines of #1780 are red there; closes when the baseline moves past 0.34.0",
    ),
    "an_interrupted_run_table_created_again_mysql": (
        "0acd99b5",
        "2026-12-27: control: MySQL shows a login no number of a table, so nothing is compared; the cells of the other SQL engines of #1820 are red there; closes when the baseline moves past 0.34.0",
    ),
    "an_invisible_column_is_never_read_in_every_batch_mode_oracle": (
        "37af50f6",
        "2026-12-27: control: Oracle reads its own columns already; the MongoDB cell of #1940 is red there; closes when the baseline moves past 0.34.0",
    ),
    "cdc_concurrent_writers_capture_converges_to_source_state": (
        "b17c8f7f",
        "2026-12-27: type edit: the expected rows are held in an ordered map; the message cells of #1936 are red there; closes when the baseline moves past 0.34.0",
    ),
    "doctor_notes_unreadable_harm_views_for_a_least_privilege_user": (
        "6f3f85bf",
        "2026-12-27: fixture edit: the login is made by a shared helper; the log-right cells of #1913 are red there; closes when the baseline moves past 0.34.0",
    ),
    "incremental_login_picks_another_schema_mysql": (
        "1a1f1427",
        "2026-12-27: control: the database of a bare name is in the MySQL URL; the cells of the other SQL engines of #1780 are red there; closes when the baseline moves past 0.34.0",
    ),
    "incremental_table_dropped_and_created_again_mysql": (
        "0acd99b5",
        "2026-12-27: control: MySQL shows a login no number of a table, so nothing is compared; the cells of the other SQL engines of #1820 are red there; closes when the baseline moves past 0.34.0",
    ),
    "mssql_incremental_on_a_locking_database_warns_with_the_fix": (
        "df612fd9",
        "2026-12-27: control: an idle run warns once, before and after #1800; closes when the baseline moves past 0.34.0",
    ),
    "repaired_prefix_with_a_corrupted_part_still_fails_validate_full": (
        "5a4f8fe8",
        "2026-12-27: control of the value checksum: the fixture clears the fingerprint #1851 compares first; the changed-bytes cells of #1851 are red there; closes when the baseline moves past 0.34.0",
    ),
    "rules_over_an_empty_table_pass_every_command_mongo": (
        "c8bd8ee2",
        "2026-12-27: control: the MongoDB reader describes an empty result; the PostgreSQL and MySQL cells of #1862 are red there; closes when the baseline moves past 0.34.0",
    ),
    "rules_over_an_empty_table_pass_every_command_mssql": (
        "c8bd8ee2",
        "2026-12-27: control: the SQL Server reader describes an empty result; the PostgreSQL and MySQL cells of #1862 are red there; closes when the baseline moves past 0.34.0",
    ),
    "rules_over_an_empty_table_pass_every_command_oracle": (
        "c8bd8ee2",
        "2026-12-27: control: the Oracle reader describes an empty result; the PostgreSQL and MySQL cells of #1862 are red there; closes when the baseline moves past 0.34.0",
    ),
    "the_cut_over_of_gh_ost_and_pt_osc_leaves_the_stream_running": (
        "3decc257",
        "2026-12-27: control: a cut-over keeps the stream running before and after #1789; the replaced-table cells are red there; closes when the baseline moves past 0.34.0",
    ),
    "mongo_cdc_delivers_a_column_added_to_the_source": (
        "515fda90",
        "2026-12-27: control: a document names its own fields; the PostgreSQL and MySQL cells of #1771 are red there; closes when the baseline moves past 0.34.0",
    ),
}  # ratchet-pin: end
#: Fix commit (short sha) → pattern of the only cells it is the fix for, with its reason. Shrink-only.
FIX_SCOPE: dict[str, tuple[str, str]] = {
    "5ae3d4a5": (r"(_in_parallel|_keeps_the_run)_mssql$", "2026-11-25: #1078 fixes the text of a parallel split point read by the mssql samplers (RIVET_SOURCE_QUERY_FAILED on every parallel range, per the commit body); the cursor cells of all four engines (mssql and postgres also gained datetimeoffset(6) and timestamptz(6) keys) read no split point, and the mysql, oracle and postgres parallel cells run no mssql code; read from the diff, not measured on 0.33.0; closes when the mssql stand grades the cursor cell on 0.33.0 or the baseline moves past 0.33.0"),
    "42de3172": (r"^time_limits_hold_.*(?<!_oracle)$", "2026-12-27: #1882 changes no Oracle code path, its type probe waits for no table lock and its read kept the limit already; the source_* conformance cells run a trait method in process, never the baseline binary, so their verdict says nothing of the release; closes when the baseline moves past 0.34.0"),
    "86a776f9": (r"^(?!source_)", "2026-12-27: #1898 the source_* conformance cells run a trait method in process, never the baseline binary, so their verdict says nothing of the release; closes when the baseline moves past 0.34.0"),
    "55cb9f59": (r"^(?!source_)", "2026-12-27: #1905 the source_* conformance cells run a trait method in process, never the baseline binary, so their verdict says nothing of the release; closes when the baseline moves past 0.34.0"),
    "4349b816": (r"^(?!source_)", "2026-12-27: #1907 the source_* conformance cells run a trait method in process, never the baseline binary, so their verdict says nothing of the release; closes when the baseline moves past 0.34.0"),
    "fe515c68": (r"^(?!source_)", "2026-12-27: #1951 the source_* conformance cells run a trait method in process, never the baseline binary, so their verdict says nothing of the release; closes when the baseline moves past 0.34.0"),
    "0409a825": (r"^mongo_cdc_refuses_a_configured_collection_that_does_not_exist$", "2026-12-27: #1975 makes a stream refuse a missing collection, so its commit swaps drop_collection for create_empty_collection in the fixture of every other MongoDB stream cell; 35 of those pass on 0.34.0 with nothing else changed; closes when the baseline moves past 0.34.0"),
    "df612fd9": (r"^(a_source_whose_newest_rows_are_gone_|mssql_incremental_on_)", "2026-12-27: #1800 adds a field to ExportRequest, so its commit edits every cell that builds one; those call the source in process, never the baseline binary; closes when the baseline moves past 0.34.0"),
    "664086ee": (r"^(?!a_file_spanning_the_whole_history_|a_wide_history_read_by_keyset_)", "2026-12-31: #1770 renames the staging table to `__rivet_staging`, so its commit edits that name in two cells of the partition budget, which 0.34.0 holds too; closes when the baseline moves past 0.34.0"),
    "33c22cc9": (r"^chunked_into_bigquery_three_cycles_", "2026-12-31: #1806 moves the DROP of one compact cell behind its load, and 0.34.0 refuses that compaction too; the fix is a keyset pass that builds the base; closes when the baseline moves past 0.34.0"),
    "17184667": (r"^(?!a_first_load_whose_lease_is_taken_)", "2026-12-31: #1837 changes what the refusal says of a view, and its commit edits that text in one BigQuery cell whose leftover is a table, where the text of 0.34.0 is the same; closes when the baseline moves past 0.34.0"),
    "bf79cef9": (r"^(?!rebaseline_remedy_after_a_truncate_)", "2026-12-31: #2075 declares the slot position a failed flush leaves in one cell of the TRUNCATE remedy, which 0.34.0 holds too; closes when the baseline moves past 0.34.0"),
    "a9f3aee7": (r"(sql|oracle)$", "2027-01-01: #2122 keeps a NUL of a text key in the PostgreSQL state; 0.35.0 stores a MongoDB key without one, and a PostgreSQL text holds none, so its cell guards the new escape; measured on 0.35.0; closes when the baseline moves past 0.35.0"),
    "ee41f400": (r"^(?!a_silent_read_ends_only_with_its_server_mongo$)", "2027-01-01: #2135 ends the wait for a silent server; the MongoDB driver of 0.35.0 ends it already; measured on 0.35.0; closes when the baseline moves past 0.35.0"),
    "82a3f6dc": (r"^(?!quality_gate_fails_a_short_mongo_parallel_export$)", "2027-01-01: #2150 fails a run whose end is not stored, and its commit edits the rig of one quality-gate cell, which 0.35.0 passes too; measured on 0.35.0; closes when the baseline moves past 0.35.0"),
    "8824ccd3": (r"^(?!mssql_check_still_types_|the_axes_come_from_the_code$)", "2027-01-01: #2152 moves the fixture of one type-report cell, which 0.35.0 passes too, and edits the list of an in-process cell that never runs the baseline binary; measured on 0.35.0; closes when the baseline moves past 0.35.0"),
}
#: Fix commit (short sha) → (a test that sees its defect, reason) for a fix that credits no live cell. Shrink-only.
NO_LIVE_CELL: dict[str, tuple[str, str]] = {
    "29e487eb": (
        "allow_anonymous_signs_nothing_even_with_an_ambient_identity",
        "2026-11-16: #1034 offline test through the in-process S3 signer (tests/s3_named_profile.rs: 4 of 16 red before the fix, per the PR body), no rig cell; closes when a live MinIO cell runs allow_anonymous beside static keys or the baseline moves past 0.33.0",
    ),
    "25b76fd9": (
        "a_store_error_in_a_failure_detail_never_carries_a_registered_credential",
        "2026-11-25: #1065 lib test in crates/rivet-pipeline/src/pipeline/validate_manifest.rs, no live cell; closes when a live store cell masks a credential in a failure detail or the baseline moves past 0.33.0",
    ),
    "696d5b20": (
        "a_columns_override_on_the_blob_columns_is_refused_or_read_never_ignored",
        "2026-11-25: #1044 lib test in crates/rivet-source-mongo/src/source/mongo/mod.rs pins the override wiring, no live cell; closes when a live Mongo cell runs a blob-column override or the baseline moves past 0.33.0",
    ),
    "b61f7dc8": (
        "a_corrupt_source_is_refused_as_corrupt",
        "2026-11-25: #1087 lib test in crates/rivet-state/src/state/copy.rs, no live cell; closes when a live cell copies a corrupt SQLite state or the baseline moves past 0.33.0",
    ),
    "b0786c68": (
        "a_resume_load_into_another_database",
        "2026-12-27: #1808 the append passes that refused their own table came with #1794; the 0.34.0 source has none; closes when the baseline moves past 0.34.0",
    ),
    "bddbfa4d": (
        "live_a_slot_of_another_database_is_not_taken",
        "2026-12-27: #1826 0.34.0 has no `state move-slot`; closes when the baseline moves past 0.34.0",
    ),
    "bdd03543": (
        "edge_oracle_types_export_losslessly",
        "2026-12-27: #1835 the XMLTYPE refusal came with #1762, after 0.34.0; the cell is green there; closes when the baseline moves past 0.34.0",
    ),
    "84df7029": (
        "mongo_export_recovers_after_mid_stream_connection_cut_with_retries",
        "2026-12-27: #1869 the MongoDB driver of #1766, after 0.34.0, reports a cut reply another way; the cell is green on 0.34.0; closes when the baseline moves past 0.34.0",
    ),
    "a8863643": (
        "live_the_checks_of_a_slot_do_not_read_the_whole_table_list",
        "2026-12-27: #1886 the publication check came with #1798; in 0.34.0 no stream runs one, its publication module has no caller; closes when the baseline moves past 0.34.0",
    ),
    "55506835": (
        "mysql_cdc_steady_state_run_opens_no_extra_source_connection",
        "2026-12-27: #1895 the extra connections came with #1871, after 0.34.0; the cell is green on 0.34.0; closes when the baseline moves past 0.34.0",
    ),
    "a681076e": (
        "mongo_export_fails_cleanly_when_proxy_is_disabled_before_run",
        "2026-12-27: #1945 the advice was lost in #1900, after 0.34.0; the cell is green on 0.34.0; closes when the baseline moves past 0.34.0",
    ),
    "173ce727": (
        "live_an_open_and_its_check_look_the_table_names_up_in_one_statement",
        "2026-12-27: #1952 the repeated catalog reads came after 0.34.0; there a run over 20 tables beside 3000 others reads pg_class by its index, as main does; closes when the baseline moves past 0.34.0",
    ),
    "89326897": (
        "every_fuzz_matrix_target_is_fully_wired",
        "2026-12-27: #1981 the nightly Fuzz run did not build, the product did; that run is what sees it, and the test holds every target to it; closes when the baseline moves past 0.34.0",
    ),
}


def git(*args: str) -> str:
    """git's stdout; a failing git is an error, never an empty answer."""
    return subprocess.run([GIT, *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout


def is_ancestor(sha: str, tag: str) -> bool:
    """True when commit `sha` is in the history of `tag`; an unknown commit is not."""
    return subprocess.run([GIT, "merge-base", "--is-ancestor", sha, tag], cwd=ROOT, capture_output=True).returncode == 0


def unshipped(ledger: dict[str, V], sha_of: Callable[[str, V], str], tag: str, ancestor: Callable[[str, str], bool] = is_ancestor) -> dict[str, V]:
    """`ledger` without the entries whose fix commit is in `tag`: that fix shipped, so the entry has done its job."""
    return {k: v for k, v in ledger.items() if not ancestor(sha_of(k, v), tag)}


def active_ledgers(tag: str, ancestor: Callable[[str, str], bool] = is_ancestor, ledgers: tuple[dict, dict, dict] | None = None) -> tuple[dict[str, str], dict[str, tuple[str, str]], dict[str, tuple[str, str]]]:
    """GREEN_ON_PREV (cell → reason), FIX_SCOPE and NO_LIVE_CELL cut to the fixes made after `tag`."""
    green, scope, nolive = ledgers or (GREEN_ON_PREV, FIX_SCOPE, NO_LIVE_CELL)
    kept = unshipped(green, lambda _, v: v[0], tag, ancestor)
    return {cell: why for cell, (_, why) in kept.items()}, unshipped(scope, lambda k, _: k, tag, ancestor), unshipped(nolive, lambda k, _: k, tag, ancestor)


def prev_tag(prev: Path) -> str:
    """The release tag of the baseline binary, from its own `--version`."""
    said = run([str(prev), "--version"]).stdout
    m = re.search(r"\b(\d+\.\d+\.\d+)\b", said)
    if not m:
        raise ValueError(f"{prev} --version printed no x.y.z: {said!r}")
    return f"v{m.group(1)}"


def tests_in(text: str) -> dict[str, str]:
    """Bare name → body of every top-level `#[test] fn name()` in a Rust file."""
    return dict(TEST.findall(text))


def touched(before: str, after: str) -> set[str]:
    """The tests of `after` that `before` does not have, or has with another body."""
    was = tests_in(before)
    return {name for name, body in tests_in(after).items() if was.get(name) != body}


def product_fix(subject: str, files: list[str], roots: tuple[str, ...]) -> bool:
    """True for a `fix` commit that touches a file under any product source root."""
    return bool(FIX.match(subject)) and any(is_product(f, roots) for f in files)


def landed(subject: str, body: str = "") -> tuple[int, str]:
    """(PR number, title) of the pull request a commit lands, by a squash subject ending in `(#N)` or GitHub's merge subject with the title first in `body`; number 0 and the subject for any other commit."""
    if m := MERGED.match(subject):
        return int(m.group(1)), f"{(body.strip().splitlines() or [subject])[0]} (#{m.group(1)})"
    m = SQUASHED.search(subject)
    return (int(m.group(1)) if m else 0), subject


def units(log: list[tuple[str, list[str], str, str]], between: Callable[[str, str], list[str]]) -> list[tuple[str, str]]:
    """(sha, title) of every change in `log` rows of (sha, parents, subject, body): each landed pull request once, and each plain commit no merged pull request brought; `between` lists the commits of its second argument that its first lacks."""
    inner = {c for _, parents, subject, body in log if len(parents) > 1 and landed(subject, body)[0] for c in between(parents[0], parents[1])}
    return [(sha, landed(subject, body)[1]) for sha, parents, subject, body in log
            if landed(subject, body)[0] or (len(parents) < 2 and sha not in inner)]


def fixes(tag: str) -> list[tuple[str, str, list[str]]]:
    """(full sha, subject, files) of every `fix` change since `tag` that touches a workspace member's `src/`."""
    out, roots = [], product_src(ROOT)
    rows = [r.strip("\n").split("\x02") for r in git("log", "--reverse", "--format=%H%x02%P%x02%s%x02%b%x03", f"{tag}..HEAD").split("\x03") if r.strip()]
    log = [(sha, parents.split(), subject, body) for sha, parents, subject, body in rows]
    for sha, subject in units(log, lambda old, new: git("rev-list", f"{old}..{new}").split()):
        if FIX.match(subject) and product_fix(subject, files := git("diff", "--name-only", f"{sha}^1", sha).split(), roots):
            out.append((sha, subject, files))
    return out


def credited(fixed: list[tuple[str, str, list[str]]]) -> list[tuple[str, str, str]]:
    """(full sha, subject, cell) for every live test the `fixed` commits added or edited."""
    out = []
    for sha, subject, files in fixed:
        for f in files:
            if f.startswith("tests/live/") and f.endswith(".rs"):
                before = subprocess.run([GIT, "show", f"{sha}^:{f}"], cwd=ROOT, capture_output=True, text=True).stdout
                out += [(sha, subject, name) for name in sorted(touched(before, git("show", f"{sha}:{f}")))]
    return out


def runnable(text: str) -> dict[str, str]:
    """[`tests_in`] and the SQLite half of every `state_cells!(fn name)` of a Rust file, by the name nextest gives it."""
    paired = set(re.findall(r"^state_cells!\(fn (\w+)\);", text, re.M))
    return tests_in(text) | {f"{name}::sqlite": body for name, body in STATE_FN.findall(text) if name in paired}


def marks_in(text: str) -> list[tuple[int, str, list[str]]]:
    """(PR number, marked fn, cells) of every `Fix cell of #N` in a Rust file: the cells are the marked test, or the tests that call the marked body."""
    out, tests = [], runnable(text)
    for doc, fn in DOCUMENTED.findall(text):
        for numbers, engines in MARK.findall(doc):
            cells = [n for n, body in tests.items() if n.split("::")[0] == fn or re.search(rf"\b{fn}\(", body)]
            if engines:
                cells = [n for n in cells if n.split("::")[0].endswith(tuple(f"_{e}" for e in engines.split(", ")))]
            out += [(int(n), fn, sorted(cells)) for n in re.findall(r"\d+", numbers)]
    return out


def marked(fixed: list[tuple[str, str, list[str]]], marks: list[tuple[int, str, list[str]]], subjects: list[str]) -> list[tuple[str, str, str]]:
    """(full sha, subject, cell) for every test a marker gives to one of the `fixed` commits; a marker for no commit of `subjects`, or with no cell, is a ValueError."""
    known, by_number = {landed(s)[0] for s in subjects}, {landed(subject)[0]: (sha, subject) for sha, subject, _ in fixed}
    wrong = [f"`Fix cell of #{n}` on {fn} names no commit" for n, fn, _ in marks if n not in known]
    wrong += [f"`Fix cell of #{n}` on {fn} reaches no live test" for n, fn, cells in marks if not cells]
    if wrong:
        raise ValueError("; ".join(wrong))
    return [(*by_number[n], cell) for n, _, cells in marks if n in by_number for cell in cells]


def bare_name(name: str) -> str:
    """nextest's `module::cell` without the module; the half of a `state_cells!` pair stays."""
    return re.sub(r"^.*?::(?=\w+(::(sqlite|postgres))?$)", "", name)


def live_texts() -> list[str]:
    """The text of every file of tests/live."""
    return [f.read_text() for f in sorted((ROOT / "tests" / "live").glob("*.rs"))]


def scoped(sha: str, name: str, scope: dict[str, tuple[str, str]]) -> bool:
    """False when `scope` names `sha` and `name` is not among the cells that commit is the fix for."""
    return all(re.search(pat, name) for known, (pat, _) in scope.items() if sha.startswith(known))


def live_cells(seen: list[tuple[str, str, str]], scope: dict[str, tuple[str, str]] | None = None) -> list[tuple[str, str, str]]:
    """The `seen` credits that are in scope, still in tests/live, and not an open defect's."""
    scope = FIX_SCOPE if scope is None else scope
    now = {n for text in live_texts() for n in runnable(text)}
    return [(sha, subject, name) for sha, subject, name in seen
            if scoped(sha, name, scope) and name in now and not name.startswith("open_defect_")]


def fix_cells(seen: list[tuple[str, str, str]], scope: dict[str, tuple[str, str]] | None = None) -> dict[str, str]:
    """Bare cell name → the `fix` commit that added or edited it (the last one wins)."""
    return {name: f"{sha[:8]} {subject}" for sha, subject, name in live_cells(seen, scope)}


def derive(tag: str) -> tuple[list, list, dict, dict, dict, dict[str, str]]:
    """(fix commits, credited cells, GREEN_ON_PREV, FIX_SCOPE, NO_LIVE_CELL, cells) since `tag`: what the stage runs and the stand preflight asks servers for."""
    fixed = fixes(tag)
    edited = credited(fixed)
    by_mark = marked(fixed, [m for text in live_texts() for m in marks_in(text)], git("log", "--format=%s", "HEAD").splitlines())
    seen = edited + [c for c in by_mark if c not in edited]
    green, scope, nolive = active_ledgers(tag)
    return fixed, seen, green, scope, nolive, fix_cells(seen, scope)


def proving(kept: list[tuple[str, str, str]], edited: list[tuple[str, str, str]], skipped: set[str]) -> list[tuple[str, str, str]]:
    """`kept` without the credits that only a marker gives and whose cell skipped itself."""
    return [c for c in kept if c in edited or c[2] not in skipped]


def uncelled(fixed: list[tuple[str, str, list[str]]], kept: list[tuple[str, str, str]]) -> list[tuple[str, str]]:
    """(sha, subject) of every `fixed` commit that has no cell among `kept`."""
    has = {sha for sha, _, _ in kept}
    return [(sha, subject) for sha, subject, _ in fixed if sha not in has]


def test_fns() -> set[str]:
    """Every `fn name(` under src/, crates/ and tests/."""
    return {n for d in ("src", "crates", "tests") for f in (ROOT / d).rglob("*.rs") for n in re.findall(r"\bfn (\w+)\(", f.read_text())}


def grade_uncelled(missing: list[tuple[str, str]], ledger: dict[str, tuple[str, str]], fns: set[str], tag: str) -> list[tuple[str, str, str]]:
    """(status, id, line) per fix commit with no live cell and per ledger entry that no such commit uses."""
    rows = []
    for sha, subject in missing:
        known = next((k for k in ledger if sha.startswith(k)), None)
        if known is None:
            rows.append(("FAIL", sha[:8], f"NOT PROVEN: {subject} touches src/ and credits no live cell, so nothing of it runs on {tag}. "
                         "Edit the live #[test] it is the fix for, or name the test that sees its defect in fix_cells.NO_LIVE_CELL"))
        elif ledger[known][0] not in fns:
            rows.append(("FAIL", sha[:8], f"NOT PROVEN: NO_LIVE_CELL names {ledger[known][0]}, which no file under src/ or tests/ defines"))
        else:
            rows.append(("SKIP", sha[:8], f"NOT RUN on {tag}: {subject} credits no live cell; its test is {ledger[known][0]} ({ledger[known][1]})"))
    used = {k for k in ledger for sha, _ in missing if sha.startswith(k)}
    rows += [("FAIL", k, f"STALE: no fix commit since {tag} lacks a live cell under it; remove it from NO_LIVE_CELL") for k in sorted(set(ledger) - used)]
    return rows


def select(cells: dict[str, str], allowed: dict[str, str], only: list[str] | None) -> tuple[dict[str, str], dict[str, str], list[str]]:
    """`cells` and `allowed` cut to the names in `only`, and the names in `only` that are in neither."""
    if not only:
        return cells, allowed, []
    return ({c: w for c, w in cells.items() if c in only}, {c: w for c, w in allowed.items() if c in only},
            sorted(n for n in set(only) if n not in cells and n not in allowed))


def placed(cells: dict[str, str], part: str | None, table: list[tuple[str, str, str]]) -> dict[str, str]:
    """The `cells` that the live-test `table` places in `part`; all of them when None, and one the table lacks is hosted."""
    places = {name: place for _, name, place in table}
    return {c: w for c, w in cells.items() if part is None or places.get(c, HOSTED) == part}


def stale_scope(seen: list[tuple[str, str, str]], scope: dict[str, tuple[str, str]]) -> list[str]:
    """FIX_SCOPE entries whose commit is not in `seen`, or whose pattern keeps none of its cells or drops none."""
    rows = []
    for known, (pat, _) in sorted(scope.items()):
        names = [n for sha, _, n in seen if sha.startswith(known)]
        if not any(re.search(pat, n) for n in names) or all(re.search(pat, n) for n in names):
            rows.append(known)
    return rows


def grade(cells: dict[str, str], verdicts: dict[str, str], skipped: dict[str, str], allowed: dict[str, str],
          tag: str, panics: dict[str, str] | None = None, stand: stand_health.StandVerdict = stand_health.ALIVE) -> list[tuple[str, str, str]]:
    """(status, cell, line) per fix cell and per ledger entry; `verdicts` is bare name → nextest status on `tag`, `panics` its first panic line, `stand` the watchdog's verdict over the run."""
    panics = panics or {}
    rows = []
    for cell, why in sorted(cells.items()):
        verdict = verdicts.get(cell)
        if cell in skipped:
            rows.append(("SKIP", cell, f"NOT GRADED on {tag}: self-skipped there ({skipped[cell]})"))
        elif verdict not in ("PASS", "LEAK") and not (seen := stand_health.classify([stand_health.from_text(panics.get(cell, "")), stand])).alive:
            rows.append(("INFRA", cell, f"NOT PROVEN: red on {tag} only because its stand was {seen.kind.value} ({seen.reason}); "
                         "bring the stand up and run it again"))
        elif verdict is None:
            rows.append(("FAIL", cell, f"NOT RUN on {tag}: nextest gave no verdict ({why})"))
        elif verdict in ("PASS", "LEAK"):
            if cell in allowed:
                rows.append(("PASS", cell, f"green on {tag}, allowed: {allowed[cell]}"))
            else:
                rows.append(("FAIL", cell, f"VACUOUS FIX CELL: passes on {tag}, the release without the fix ({why}). "
                             "Make it fail there, or give its reason in fix_cells.GREEN_ON_PREV"))
        elif cell in allowed:
            rows.append(("FAIL", cell, f"STALE: red on {tag} and listed in GREEN_ON_PREV; remove the entry"))
        else:
            rows.append(("PASS", cell, f"red on {tag}, as its fix requires ({why})"))
    for cell in sorted(set(allowed) - set(cells)):
        rows.append(("FAIL", cell, f"STALE: no fix commit since {tag} touches it; remove it from GREEN_ON_PREV"))
    return rows


def alone_again(first: tuple[dict, dict, dict], leg: Callable[[str], tuple[dict, dict, dict]]) -> tuple[dict, dict, dict]:
    """(verdicts, self-skips, panics) of `first`, with each cell that asked to run alone taken from a second `leg`."""
    verdicts, skipped, panics = first
    owed = sorted(n for n, why in skipped.items() if "RIVET_TEST_EXCLUSIVE" in why)
    if not owed:
        return first
    v2, s2, p2 = leg(" | ".join(f"test(={n})" for n in owed))
    return ({n: v for n, v in verdicts.items() if n not in owed} | v2,
            {n: w for n, w in skipped.items() if n not in owed} | s2, panics | p2)


def in_process(skipped: dict[str, str], leg: Callable[[str], tuple[dict, dict, dict]]) -> set[str]:
    """The cells that skipped for want of a Postgres state and pass a second `leg`, whose `rivet` only fails: they never start the binary."""
    owed = sorted(n for n, why in skipped.items() if "RIVET_TEST_STATE_URL" in why)
    if not owed:
        return set()
    verdicts, skips, _ = leg(" | ".join(f"test(={n})" for n in owed))
    return {n for n in owed if verdicts.get(n) in ("PASS", "LEAK") and n not in skips}


def with_own_state(first: tuple[dict, dict, dict], inside: set[str], leg: Callable[[str], tuple[dict, dict, dict]]) -> tuple[dict, dict, dict]:
    """(verdicts, self-skips, panics) of `first`, with each cell that skipped for want of a Postgres state, and is not `inside`, taken from a second `leg`."""
    verdicts, skipped, panics = first
    owed = sorted(n for n, why in skipped.items() if "RIVET_TEST_STATE_URL" in why and n not in inside)
    if not owed:
        return first
    v2, s2, p2 = leg(" | ".join(f"test(={n})" for n in owed))
    return ({n: v for n, v in verdicts.items() if n not in owed} | v2, {n: w for n, w in skipped.items() if n not in owed} | s2, panics | p2)


def failing_rivet(at: Path) -> Path:
    """A `rivet` in the directory `at` that exits 97 whatever it is asked."""
    at.mkdir(parents=True, exist_ok=True)
    stub = at / "rivet"
    stub.write_text("#!/bin/sh\nexit 97\n")
    stub.chmod(0o755)
    return stub


def verify_fix_cells(led: Ledger, only: list[str] | None = None, part: str | None = None) -> None:
    """Run the fix cells since the baseline's tag that `part` holds (all when None) through the baseline binary, one ledger row per cell; the rows with no cell are the hosted part's."""
    from .regression import _require_prev_binary
    from .live_modules import EXCLUSIVE_ENV, live_test_table
    from .scenarios import nextest_live, work_dir
    led.phase("fix cells · each must fail on the previous release")
    prev = _require_prev_binary(led, "all", "-", SCEN, "-", "fix cells")
    if prev is None:
        return
    try:
        tag = prev_tag(prev)
        fixed, seen, green, scope, nolive, cells = derive(tag)
    except (ValueError, subprocess.CalledProcessError) as e:
        led.failed("all", "-", SCEN, "-", f"fix cells: the set could not be derived: {e}", getattr(e, "stderr", "") or "")
        return
    cells, allowed, unmatched = select(cells, green, only)
    every, cells = cells, placed(cells, part, live_test_table())
    rest = part in (None, HOSTED) and not only
    allowed = {c: w for c, w in allowed.items() if c in cells or (part in (None, HOSTED) and c not in every)}
    if unmatched:
        led.failed("all", "-", SCEN, "-", f"fix cells: the selection names no fix cell since {tag}: {', '.join(unmatched)}")
    if not cells:
        n = len(git("log", "--no-merges", "--format=%h", f"{tag}..HEAD").split())
        if every:
            led.passed("all", "-", SCEN, "-", f"fix cells: none of the {len(every)} since {tag} needs the {part} part")
        elif not unmatched:
            led.passed("all", "-", SCEN, "-", f"fix cells: no fix commit among the {n} since {tag} adds or edits a live cell")
        verdicts, skipped, panics, inside = {}, {}, {}, set()
    else:
        since = stand_health.BOOK.mark()
        env = {"RIVET_BIN": str(prev), "RIVET_BIN_OVERRIDE": str(prev),
               "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": "", "RIVET_TEST_STATE_URL": ""}

        def leg(log: str, expr: str, extra: dict[str, str], threads: int | None) -> tuple[dict, dict, dict]:
            """One nextest leg over the baseline binary: (verdicts, self-skips, panics)."""
            got, _, skips, first = nextest_live(work_dir() / log, expr, env=env | extra, threads=threads)
            return got, skips, first

        verdicts, skipped, panics = alone_again(
            leg("fix_cells_prev.log", "test(/::(" + "|".join(sorted(cells)) + ")$/)", {}, None),
            lambda expr: leg("fix_cells_prev_alone.log", expr, EXCLUSIVE_ENV, 1))
        state = os.environ.get("RIVET_GATE_STATE_URL") or os.environ.get("RIVET_TEST_STATE_URL")
        stub = str(failing_rivet(work_dir() / "fix_cells_no_rivet"))
        inside = in_process(skipped if state else {}, lambda expr: leg(
            "fix_cells_in_process.log", expr, {"RIVET_BIN": stub, "RIVET_BIN_OVERRIDE": stub, "RIVET_TEST_STATE_URL": state}, None))
        if own := state and isolate_state_db(state, f"fix_cells_{os.getpid()}"):
            verdicts, skipped, panics = with_own_state((verdicts, skipped, panics), inside, lambda expr: leg(
                "fix_cells_own_state.log", expr, {"RIVET_TEST_STATE_URL": own}, None))

    def bare(d: dict[str, str]) -> dict[str, str]:
        """`d` keyed by the bare cell name."""
        return {bare_name(name): v for name, v in d.items()}

    no_binary = {bare_name(n) for n in inside}
    for cell in sorted(no_binary):
        led.skipped("all", "-", SCEN, cell, f"fix cell · {cell} — NO FIX CELL: it passes with a rivet that only fails, so it never starts the binary "
                    f"({cells.pop(cell)})", cause=SkipCause.DESIGN)
    record = {"PASS": led.passed, "FAIL": led.failed, "INFRA": led.ungraded}
    stand = stand_health.judge("", since) if cells else stand_health.ALIVE
    for status, cell, line in grade(cells, bare(verdicts), bare(skipped), allowed, tag, bare(panics), stand):
        if status == "SKIP":
            led.skipped("all", "-", SCEN, cell, f"fix cell · {cell} — {line}", cause=SkipCause.ENV)
        else:
            record[status]("all", "-", SCEN, "-", f"fix cell · {cell} — {line}")
    for known in [] if not rest else stale_scope(seen, scope):
        led.failed("all", "-", SCEN, "-", f"fix scope · {known} — STALE: its commit is not among the fixes since {tag}, "
                   "or its pattern no longer separates the cells it credits; remove it from FIX_SCOPE")
    kept = [c for c in proving(live_cells(seen, scope), credited(fixed), set(bare(skipped))) if c[2] not in no_binary]
    for status, sha, line in [] if not rest else grade_uncelled(uncelled(fixed, kept), nolive, test_fns(), tag):
        if status == "SKIP":
            led.skipped("all", "-", SCEN, sha, f"fix commit · {sha} — {line}", cause=SkipCause.DESIGN)
        else:
            led.failed("all", "-", SCEN, "-", f"fix commit · {sha} — {line}")


def _a_merged_pull_request_is_one_change() -> None:
    """A pull request counts once by its title, squashed or merged; its branch commits do not, a commit of no pull request and a squash that a merge brought do."""
    log = [("s1", ["p"], "fix(a): squashed (#1)", ""), ("b1", ["s1"], "fix: first try", ""), ("b2", ["b1", "s1"], "Merge branch 'main' into x", ""),
           ("m2", ["s1", "b2"], "Merge pull request #2 from o/x", "fix(b): merged\n\nbody"), ("s3", ["s1"], "fix(c): of main (#3)", ""),
           ("m4", ["m2", "s3"], "Merge pull request #4 from o/main", "Merge main"), ("m5", ["m4", "b5"], "fix(d): merged under its title (#5)", ""),
           ("b5", ["m4"], "fix: inner", ""), ("w1", ["m5"], "fix: not in a pull request yet", "")]
    brought = {("s1", "b2"): ["b1", "b2"], ("m2", "s3"): ["s3"], ("m4", "b5"): ["b5"]}
    got = units(log, lambda old, new: brought[old, new])
    assert got == [("s1", "fix(a): squashed (#1)"), ("m2", "fix(b): merged (#2)"), ("s3", "fix(c): of main (#3)"), ("m4", "Merge main (#4)"),
                   ("m5", "fix(d): merged under its title (#5)"), ("w1", "fix: not in a pull request yet")], got
    fixed = [(sha, title, []) for sha, title in got if FIX.match(title)]
    subjects = [subject for _, _, subject, _ in log]
    assert marked(fixed, [(2, "f", ["cell"])], subjects) == [("m2", "fix(b): merged (#2)", "cell")]
    assert marked(fixed, [(4, "f", ["cell"])], subjects) == [], "a pull request that is no fix gets no cell"
    try:
        marked(fixed, [(6, "f", ["cell"])], subjects)
    except ValueError as e:
        assert "#6" in str(e) and "names no commit" in str(e), e
    else:
        raise AssertionError("a marker of a number that nothing landed must fail the derivation")


def _self_test() -> None:
    """The derivation and the grade on fixtures: a vacuous fix cell is the one row that fails."""
    before = '#[test]\n#[ignore = "live"]\nfn kept() {\n    a();\n}\n\n#[test]\nfn edited() {\n    assert!(x);\n}\n\nfn helper() {\n}\n'
    after = before.replace("assert!(x);", "assert_eq!(x, 1);") + '\n#[test]\n#[ignore = "live"]\npub fn added() {\n    if a {\n        b();\n    }\n}\n'
    assert set(tests_in(after)) == {"kept", "edited", "added"}, tests_in(after)
    assert touched(before, after) == {"edited", "added"} and touched("", before) == {"kept", "edited"}
    roots = product_src(ROOT)
    assert all(product_fix("fix(state): x", [f"{r}a.rs"], roots) for r in roots) and "crates/rivet-state/src/" in roots, roots
    assert not product_fix("fix(state): x", ["tests/a.rs", "docs/a.md"], roots) and not product_fix("docs: x", ["src/a.rs"], roots)
    assert FIX.match("fix(cdc): x") and FIX.match("fix: x") and not FIX.match("fixture: x") and not FIX.match("test(fix): x")
    _a_merged_pull_request_is_one_change()
    cells = {"red": "a1 fix(x): one", "green": "a1 fix(x): one", "control": "b2 fix(y): two", "skipped": "b2 fix(y): two", "gone": "b2 fix(y): two"}
    on_prev = {"red": "FAIL", "green": "PASS", "control": "LEAK", "skipped": "PASS"}
    rows = {c: (s, line) for s, c, line in grade(cells, on_prev, {"skipped": "no RIVET_TEST_STATE_URL"}, {"control": "a control"}, "v1.2.3")}
    assert rows["red"][0] == "PASS" and "red on v1.2.3" in rows["red"][1], rows["red"]
    assert rows["green"][0] == "FAIL" and rows["green"][1].startswith("VACUOUS FIX CELL: passes on v1.2.3"), rows["green"]
    assert rows["control"] == ("PASS", "green on v1.2.3, allowed: a control"), rows["control"]
    assert rows["skipped"] == ("SKIP", "NOT GRADED on v1.2.3: self-skipped there (no RIVET_TEST_STATE_URL)"), rows["skipped"]
    assert rows["gone"][0] == "FAIL" and "no verdict" in rows["gone"][1], rows["gone"]
    stale = grade({"red": "a1 fix"}, {"red": "FAIL"}, {}, {"red": "r", "old": "r"}, "v1.2.3")
    assert [(s, c, line.split(":")[0]) for s, c, line in stale] == [("FAIL", "red", "STALE"), ("FAIL", "old", "STALE")], stale
    down = {"red": "RIVET-STAND-DOWN mongos: live test requires MongoShard reachable on 127.0.0.1:27991."}
    proof = {c: (s, line) for s, c, line in grade({"red": "a1 fix"}, {"red": "FAIL"}, {}, {}, "v1.2.3", down)}
    assert proof["red"][0] == "INFRA" and proof["red"][1].startswith("NOT PROVEN: red on v1.2.3 only because its stand was DOWN"), proof
    watched = stand_health.down("the state DB stopped answering")
    gone = {c: (s, line) for s, c, line in grade({"red": "a1 fix", "ok": "a1 fix"}, {"red": "FAIL", "ok": "PASS"}, {}, {}, "v1.2.3", None, watched)}
    assert gone["red"][0] == "INFRA" and "the state DB stopped answering" in gone["red"][1], "a red that ran while the watchdog said DOWN is the stand's"
    assert gone["ok"][0] == "FAIL", "a pass is a pass, but a fix cell that passes on the previous release is still vacuous"
    unread = grade({"red": "a1 fix"}, {"red": "FAIL"}, {}, {}, "v1.2.3", None, stand_health.unreadable("docker events exited 1"))
    assert unread[0][0] == "INFRA" and "UNREADABLE" in unread[0][2], unread
    assert grade({"red": "a1 fix"}, {}, {}, {}, "v1.2.3", None, watched)[0][0] == "INFRA", "no verdict while the stand is down is the stand's"
    real = {"red": "assertion `left == right` failed: delivered 6 of 10"}
    assert grade({"red": "a1 fix"}, {"red": "FAIL"}, {}, {}, "v1.2.3", real)[0][0] == "PASS"
    scope = {"ab12": (r"^sharded_", "r")}
    assert scoped("ab12cd34", "sharded_a", scope) and not scoped("ab12cd34", "port_env", scope) and scoped("ff00", "port_env", scope)
    seen = [("ab12cd34", "fix: x", "sharded_a"), ("ab12cd34", "fix: x", "port_env")]
    assert stale_scope(seen, scope) == [] and stale_scope(seen[:1], scope) == ["ab12"] and stale_scope(seen[1:], scope) == ["ab12"]
    assert stale_scope([("ff00", "fix: y", "port_env")], scope) == ["ab12"]
    shipped = {"aa11", "bb22"}
    ledger = {"cell_a": ("aa11", "r"), "cell_b": ("cc33", "r")}
    assert unshipped(ledger, lambda _, v: v[0], "v1", lambda sha, tag: sha in shipped) == {"cell_b": ("cc33", "r")}, "a shipped fix leaves the ledger"
    mixed = ({"c1": ("aa11aa11", "r1"), "c2": ("cc33cc33", "r2")}, {"aa11aa11": ("p", "r"), "cc33cc33": ("q", "r")}, {"aa11aa11": ("f", "r"), "cc33cc33": ("g", "r")})
    kept = active_ledgers("v1", lambda sha, tag: sha.startswith("aa11"), mixed)
    assert kept == ({"c2": "r2"}, {"cc33cc33": ("q", "r")}, {"cc33cc33": ("g", "r")}), "every ledger drops the entries of a shipped fix and no other"
    body = "/// A shared body. Fix cell of #7, #8 (red, blue).\nfn shared(k: K) {\n}\n\n"
    wrapper = '#[test]\n#[ignore = "live"]\nfn stem_{0}() {{\n    shared(K::{0});\n}}\n\n'
    paired = "/// Fix cell of #9.\nfn one(state: &StateCell) {\n}\nstate_cells!(fn one);\n\n/// Fix cell of #9.\n#[test]\nfn plain() {\n}\n"
    source = body + "".join(wrapper.format(e) for e in ("green", "red", "blue")) + paired
    marks = marks_in(source)
    pair = ["stem_blue", "stem_red"]
    assert marks == [(7, "shared", pair), (8, "shared", pair), (9, "one", ["one::sqlite"]), (9, "plain", ["plain"])], marks
    ours, all_subjects = [("aa11", "fix: a (#7)", []), ("bb22", "fix: b (#9)", [])], ["fix: a (#7)", "fix: old (#8)", "fix: b (#9)"]
    credits = marked(ours, marks, all_subjects)
    assert credits == [("aa11", "fix: a (#7)", c) for c in pair] + [("bb22", "fix: b (#9)", c) for c in ("one::sqlite", "plain")], "a shipped number credits nothing"
    for bad, why in (((70, "f", ["c"]), "names no commit"), ((7, "f", []), "reaches no live test")):
        try:
            marked(ours, [bad], all_subjects)
        except ValueError as e:
            assert why in str(e), e
        else:
            raise AssertionError(f"a marker that {why} was taken")
    assert [c[2] for c in proving(credits, credits[:1], {"stem_blue", "plain"})] == ["stem_blue", "stem_red", "one::sqlite"], "a marked cell that skips proves nothing"
    assert [bare_name(n) for n in ("m::x", "m::x::sqlite", "a::m::x")] == ["x", "x::sqlite", "x"]
    asked = {"m::a": "run with RIVET_TEST_EXCLUSIVE=1", "m::b": "no server"}
    ran = alone_again(({"m::a": "PASS", "m::b": "PASS", "m::c": "FAIL"}, asked, {"m::c": "p"}), lambda expr: ({"m::a": "FAIL"} if expr == "test(=m::a)" else {}, {}, {"m::a": "q"}))
    assert ran == ({"m::a": "FAIL", "m::b": "PASS", "m::c": "FAIL"}, {"m::b": "no server"}, {"m::a": "q", "m::c": "p"}), ran
    owing = {"m::a": "RIVET_TEST_STATE_URL unset", "m::b": "RIVET_TEST_STATE_URL unset", "m::c": "RIVET_TEST_STATE_URL unset", "m::d": "no server"}
    stubbed = {"test(=m::a) | test(=m::b) | test(=m::c)": ({"m::a": "PASS", "m::b": "FAIL", "m::c": "PASS"}, {"m::c": "no server"}, {})}
    assert in_process(owing, stubbed.__getitem__) == {"m::a"}, "only a cell green beside a failing rivet runs in the test process"
    assert in_process({"m::d": "no server"}, stubbed.__getitem__) == set(), "no cell owes the state, so no leg runs"
    first = ({"m::a": "PASS", "m::b": "PASS", "m::d": "PASS"}, {n: w for n, w in owing.items() if n != "m::c"}, {})
    again = with_own_state(first, {"m::a"}, {"test(=m::b)": ({"m::b": "FAIL"}, {}, {"m::b": "q"})}.__getitem__)
    assert again == ({"m::a": "PASS", "m::d": "PASS", "m::b": "FAIL"}, {"m::a": owing["m::a"], "m::d": "no server"}, {"m::b": "q"}), again
    for text in live_texts():
        read = sum(len(MARK.findall(doc)) for doc, _ in DOCUMENTED.findall(text))
        assert text.count("Fix cell of #") == read, f"{text.count('Fix cell of #')} markers are written and {read} are read"
        assert all(cells for _, _, cells in marks_in(text)), "a marker of tests/live reaches no live test"
    assert is_ancestor("HEAD", "HEAD") and not is_ancestor("0" * 40, "HEAD"), "an unknown commit is never shipped"
    assert all(len(sha) == 8 and why.strip() for sha, why in GREEN_ON_PREV.values()), "a GREEN_ON_PREV entry has no commit or reason"
    assert all(pat and why.strip() for pat, why in FIX_SCOPE.values()), "a FIX_SCOPE entry has no pattern or reason"
    assert all(re.compile(pat) for pat, _ in FIX_SCOPE.values()), "a FIX_SCOPE pattern does not compile"
    here = {n for f in (ROOT / "tests" / "live").glob("*.rs") for n in tests_in(f.read_text())}
    assert len(here) > 1000, f"the test pattern reads {len(here)} live cells: it stopped matching"
    fixed = [("aa11aa11", "fix: a", ["src/a.rs"]), ("bb22bb22", "fix: b", ["src/b.rs"]), ("cc33cc33", "fix: c", ["src/c.rs"])]
    assert uncelled(fixed, [("aa11aa11", "fix: a", "cell_a")]) == [("bb22bb22", "fix: b"), ("cc33cc33", "fix: c")], "a fix with a cell is celled"
    assert uncelled(fixed, []) == [(sha, subject) for sha, subject, _ in fixed], "no cell at all leaves every fix uncelled"
    ledger = {"bb22": ("lib_b", "r"), "cc33": ("gone_fn", "r"), "ee55": ("lib_b", "r")}
    missing = [("bb22bb22", "fix: b"), ("cc33cc33", "fix: c"), ("dd44dd44", "fix: d")]
    credit = {i: (s, line) for s, i, line in grade_uncelled(missing, ledger, {"lib_b"}, "v1.2.3")}
    assert credit["bb22bb22"][0] == "SKIP" and credit["bb22bb22"][1].startswith("NOT RUN on v1.2.3"), credit["bb22bb22"]
    assert credit["cc33cc33"][0] == "FAIL" and "gone_fn" in credit["cc33cc33"][1], "a ledger entry naming no test is not a proof"
    assert credit["dd44dd44"][0] == "FAIL" and credit["dd44dd44"][1].startswith("NOT PROVEN"), "a fix that credits nothing and is not listed fails"
    assert credit["ee55"][0] == "FAIL" and credit["ee55"][1].startswith("STALE"), credit["ee55"]
    assert grade_uncelled([], {}, set(), "v1.2.3") == [], "no uncelled fix and no entry grades nothing"
    kept, free, unmatched = select({"x": "w", "y": "w"}, {"z": "r"}, ["x", "typo", "z"])
    assert (kept, free, unmatched) == ({"x": "w"}, {"z": "r"}, ["typo"]), "a name that is no fix cell is reported"
    assert select({"x": "w"}, {"z": "r"}, None) == ({"x": "w"}, {"z": "r"}, []) and select({"x": "w"}, {}, ["a", "b"])[2] == ["a", "b"]
    table = [("m", "a", HOSTED), ("m", "b", "devbox")]
    split = [placed({"a": "w", "b": "w", "new": "w"}, p, table) for p in (HOSTED, "devbox", "replicas")]
    assert split == [{"a": "w", "new": "w"}, {"b": "w"}, {}] and placed({"b": "w"}, None, table) == {"b": "w"}, "each cell runs in one part, one the table lacks in the hosted one"
    fns = test_fns()
    assert len(fns) > 1000, f"the fn pattern reads {len(fns)} functions: it stopped matching"
    assert all(len(k) == 8 and fn in fns for k, (fn, _) in NO_LIVE_CELL.items()), "a NO_LIVE_CELL entry names no test or a short sha"
    assert all(re.match(r"\d{4}-\d{2}-\d{2}: \S", why) for _, why in NO_LIVE_CELL.values()), "a NO_LIVE_CELL entry has no dated reason"
    print("self-test ok: a fix cell that passes on the previous release fails the stage; a listed control does not")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        _self_test()
        raise SystemExit(0)
    _led = Ledger()
    verify_fix_cells(_led, sys.argv[1:] or None)
    raise SystemExit(_led.report())

"""Known reds: gate failures acknowledged with a reason and an expiry, so a red gate on main
is red ONLY for recorded reasons. A matching failure is reported as KNOWN, not blocking; an
expired entry blocks again; an entry that no failure matched in a FULL run blocks too (fixed —
remove it). Matched by the whole failure message, one entry per acknowledged defect.

An open product defect is pinned by a live_suite cell that asserts the CORRECT behaviour and so
fails until the fix lands: the cell is named `open_defect_*` and marked `live+gate-only` (CI has no
such ledger and would only go red), and its entry here is `<module>::<fn> — <its first panic line>`,
the defect's own symptom. The fix PR deletes the entry; the cell stays as the regression guard.
"""

from __future__ import annotations

import datetime as _dt
import re
import sys
from dataclasses import dataclass


@dataclass(frozen=True)
class KnownRed:
    match: str
    reason: str
    expires: str  # YYYY-MM-DD
    alt: tuple[str, ...] = ()
    by_class: bool = False

    def keys(self) -> tuple[str, ...]:
        """Every whole failure message this one defect may print."""
        return (self.match, *self.alt)


_EXPIRES = "2026-12-15"
GATE, ISLAND, OFFLINE, NIGHTLY = "gate", "island", "offline", "nightly"
_ISLAND_TIER = re.compile(r"\] full: ")
_OFFLINE_TIER = re.compile(r"\[offline\]: ")
_NIGHTLY_KEY = re.compile(r"^nightly\[")
_GATE_CLASS = re.compile(r"^(?P<matrix>[a-z_]+)\[(?P<kind>[a-z_]+)\](?: (?P<tier>[a-z]+))?: (?P<cause>[A-Z_]+) over ")
_CELL = re.compile(r"^(?P<cell>[A-Za-z_]\w*::\w[\w:]*) — ")
_DATED = re.compile(r"\b20\d\d-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])\b")
_ORACLE_CDC_LOAD = (
    "Oracle CDC does not load yet (ADR-0037; the Oracle GA work). The previous release's `rivet init --mode cdc` writes no `load:` block, and this cell still drives the previous release through `load`, which refuses. `upgrade[oracle/cdc-load/init=this]` grades what the scaffold does promise (the baseline Parquet equals the source). The cycle stays unsupported until Oracle CDC loads. Pinned 2026-11-01 to the whole refusal line; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; reviewed 2026-11-22: unverified on stand, the cell was not run; by source the loader still refuses an Oracle CDC stream on main and in v0.33.0 (cdc_refusal_into), so the previous release still scaffolds no load block; closes when Oracle CDC loads (ADR-0037, Oracle GA); reviewed 2026-11-25: both lines printed again by the devbox gate run of main 235c5181, still red; reviewed 2026-11-28 on main cfefd496: the upgrade stage on the live stand against the v0.33.0 binary printed both lines again and upgrade[oracle/cdc-load/init=this] passed, still red; re-review 2026-12-15"
)


def nightly_key(matrix: str, kind: str, cause: str) -> str:
    """The class of a nightly red: the matrix, the engine or kind its cell names, and the first word of its cause."""
    return f"nightly[{matrix}|{kind}] {cause}"


def _open(cell: str, symptom: str, reason: str) -> KnownRed:
    """The entry of one `open_defect_*` live cell: its test path and the first line of its panic."""
    return KnownRed(f"{cell} — {symptom}", reason, _EXPIRES)



KNOWN_RED: tuple[KnownRed, ...] = (
    KnownRed("upgrade[oracle/cdc-load]: cycle1/load: prev exit 1 [RIVET_LOAD_BLOCK_MISSING]: Error: [RIVET_LOAD_BLOCK_MISSING] config has no top-level `load:` block — add `load: { target, ... }` to load into a warehouse",
             _ORACLE_CDC_LOAD,
             _EXPIRES),
    KnownRed("upgrade[oracle/cdc-load/tz=Asia/Tokyo]: cycle1/load: prev exit 1 [RIVET_LOAD_BLOCK_MISSING]: Error: [RIVET_LOAD_BLOCK_MISSING] config has no top-level `load:` block — add `load: { target, ... }` to load into a warehouse",
             _ORACLE_CDC_LOAD,
             _EXPIRES),
    KnownRed("no_silent_null[mssql] smoke: CHECK_RUN_SPLIT over 27 source->override pairs #219116ec",
             "2026-11-19: batch leg, PR-PRECHECK: check exits 0 and run refuses with RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check; the format and unmapped-column refusals are decided by check, plan and doctor since 2026-11-19 and no pair of them remains; open, closes when check decides a value-dependent refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-22 to 6 pairs: MONEY to float8 left them, check reports it lossy and names RIVET_SOURCE_VALUE_UNREPRESENTABLE, which the matrix reads as a stated refusal; reviewed 2026-11-22 on main 1606571b: smoke stage on the live stand printed this exact key, still red; #1148 may close it; reviewed 2026-11-28 on main cfefd496: the smoke and the full stage on the live stand printed this exact key (6 pairs #2fcd1a9a), still red; #1148 is merged and did not close it; re-review 2026-12-15; keyed by class 2026-11-29: the 26 promoted and 4 delivered matrix-only columns put more columns on the grid, so the pair count grows with the ledger, same cause; measured on the live stand with the release binary of 388d352a1 (smoke 15 pairs over 23 cells, full 15 pairs over 120 cells, every cell CHECK_RUN_SPLIT); re-review 2026-12-15; re-keyed 2026-12-03 from 15 to 27 pairs #219116ec: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the added pairs are the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES,
             by_class=True),
    KnownRed("no_silent_null[mysql] smoke: CHECK_RUN_SPLIT over 30 source->override pairs #61c6359e",
             "2026-11-19: batch leg, PR-PRECHECK: check exits 0 and run refuses with RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check; the format and unmapped-column refusals are decided by check, plan and doctor since 2026-11-19 and no pair of them remains; open, closes when check decides a value-dependent refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-22 to 13 pairs: DECIMAL(18,2) and DECIMAL(18,4) to float8 left them, check reports them lossy and names RIVET_SOURCE_VALUE_UNREPRESENTABLE, which the matrix reads as a stated refusal; BINARY(4) and BLOB to text and json (the byte-value refusal of #1157) stay, check reports them exact; re-keyed 2026-11-22 to 11 pairs: CHAR(36) to int4 and int8 left them, check and run read an integer cell through the one whole-cell reading (whole_int_text) and both refuse the uuid text with exit 5; reviewed 2026-11-28 on main cfefd496: the smoke and the full stage on the live stand printed this exact key (11 pairs #32896562), still red; #1148 is merged and did not close it; re-keyed 2026-11-29 to 17 pairs: the 37 mysql rows that had no delivery now declare one and join the batch grid, and 6 of them end in the same check-exit-0, run-exit-5 split (RIVET_SOURCE_VALUE_UNREPRESENTABLE), measured on the live stand with the PR build; measured 2026-11-29 on a Postgres-state stand (RIVET_GATE_STATE_URL postgres 127.0.0.1:5433), the key is the digest of the real Results whose pair names keep their spaces, a hash of the printed verdict lines (spaces turned to underscores) reads #547c697a; the pairs: BIGINT UNSIGNED and BIGINT to decimal(18,4) and decimal(9,2), BINARY(4) and BLOB to text, CHAR(36) to uuid, DECIMAL(10,2) UNSIGNED and DECIMAL(10,2) to decimal(9,2), DECIMAL(18,2) to decimal(18,4) and decimal(9,2), DECIMAL(65,0) to decimal(60,10), INT UNSIGNED, INT and MEDIUMINT UNSIGNED to decimal(9,2); the class is unchanged; re-keyed 2026-12-03 from 17 to 15 pairs #bf9b631f: BINARY(4) and BLOB to json left them, #1300 moved that refusal to a check refusal (RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH), so check and run agree on those two pairs; the other 15 are unchanged; measured twice on main f30f3814 with its release binary on the live stand; closes with the same check decision; re-review 2026-12-15; re-keyed 2026-12-03 from 15 to 30 pairs #61c6359e: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the added pairs are the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES),
    KnownRed("no_silent_null[oracle] smoke: CHECK_RUN_SPLIT over 23 source->override pairs #f51d6166",
             "2026-11-19: batch leg, PR-PRECHECK: check exits 0 and run refuses with RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check; the format and unmapped-column refusals are decided by check, plan and doctor since 2026-11-19 and no pair of them remains; open, closes when check decides a value-dependent refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-22 to 17 pairs on the release binary of 4f6638cb, the pairs of the full tier; 2026-11-22: check's one-row probe has no ORDER BY, so one binary reports a different pair set from run to run: the main run of 450a534d printed 17 pairs (#fdde23bd) and the run on the float8 grader branch 6 (#96a3fe45), the 13 pairs NUMBER to float8 and decimal, DATE and TIMESTAMP to the ns types, NUMBER(9) to int2 left it because check refused them that time, and DATE and TIMESTAMP(9) to date joined it; closes when check decides a value-dependent refusal the same way on every run; 2026-11-22: a third observed set of 16 pairs (#66641e4d) came from the main binary and the PR #1148 binary alike on the stand, so it is the probe and not the change; re-keyed 2026-11-24 by class: gate run 45353503308 slice 0 printed 8 pairs #c64bbd9d where this key held 17 and its two alts 6 and 16, the same flap, so the class holds whatever pair set a run reports (the three observed sets stay named here, no longer as alts); reviewed 2026-11-28 on main cfefd496: the smoke and the full stage on the live stand printed this class, 18 pairs #f7fe14f2 on both stages (this key held 17), still red; the class holds whatever pair set a run reports; re-review 2026-12-15; re-keyed 2026-12-03 from 17 to 23 pairs #f51d6166: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the added pairs are the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES,
             by_class=True),
    KnownRed("no_silent_null[postgres] smoke: CHECK_RUN_SPLIT over 33 source->override pairs #a3fc678e",
             "2026-11-19: batch leg, PR-PRECHECK: check exits 0 and run refuses with RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check; the format and unmapped-column refusals are decided by check, plan and doctor since 2026-11-19 and no pair of them remains; open, closes when check decides a value-dependent refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-19 to the pairs left on the branch build; reviewed 2026-11-22 on main 1606571b: smoke stage on the live stand printed this exact key, still red; #1148 may close it; reviewed 2026-11-28 on main cfefd496: the smoke and the full stage on the live stand printed this exact key (4 pairs #75e0db83), still red; #1148 is merged and did not close it; re-keyed 2026-11-29 from 4 to 14 pairs: the 10 added pairs are the rows the postgres matrix-only change now delivers (INTEGER, OID, rivet_posint, NUMERIC(38,x)) and fail the same way, check exit 0 and run exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE, measured on a throwaway postgres on devbox; re-review 2026-12-15; re-keyed 2026-12-03 from 14 to 33 pairs #a3fc678e: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the added pairs are the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES),
    KnownRed("no_silent_null[mssql] full: CHECK_RUN_SPLIT over 27 source->override pairs #219116ec",
             "2026-11-19: full tier, PR-PRECHECK: check exits 0 and run refuses with RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check; the format and unmapped-column refusals are decided by check, plan and doctor since 2026-11-19 and no pair of them remains; open, closes when check decides a value-dependent refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-22 to 6 pairs: MONEY to float8 left them, check reports it lossy and names RIVET_SOURCE_VALUE_UNREPRESENTABLE, which the matrix reads as a stated refusal; reviewed 2026-11-22 on main 1606571b: seen on the smoke and the full stage, one run each (digest #2fcd1a9a); #1148 may close it; reviewed 2026-11-28 on main cfefd496: the smoke and the full stage on the live stand printed this exact key (6 pairs #2fcd1a9a), still red; #1148 is merged and did not close it; re-review 2026-12-15; keyed by class 2026-11-29: the 26 promoted and 4 delivered matrix-only columns put more columns on the grid, so the pair count grows with the ledger, same cause; measured on the live stand with the release binary of 388d352a1 (smoke 15 pairs over 23 cells, full 15 pairs over 120 cells, every cell CHECK_RUN_SPLIT); re-review 2026-12-15; re-keyed 2026-12-03 from 15 to 27 pairs #219116ec: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the added pairs are the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES,
             by_class=True),
    KnownRed("no_silent_null[mysql] full: CHECK_RUN_SPLIT over 30 source->override pairs #61c6359e",
             "2026-11-19: full tier, PR-PRECHECK: check exits 0 and run refuses with RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check; the format and unmapped-column refusals are decided by check, plan and doctor since 2026-11-19 and no pair of them remains; open, closes when check decides a value-dependent refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-22 to 13 pairs: DECIMAL(18,2) and DECIMAL(18,4) to float8 left them, check reports them lossy and names RIVET_SOURCE_VALUE_UNREPRESENTABLE, which the matrix reads as a stated refusal; BINARY(4) and BLOB to text and json (the byte-value refusal of #1157) stay, check reports them exact; re-keyed 2026-11-22 to 11 pairs: CHAR(36) to int4 and int8 left them, check and run read an integer cell through the one whole-cell reading (whole_int_text) and both refuse the uuid text with exit 5; reviewed 2026-11-28 on main cfefd496: the smoke and the full stage on the live stand printed this exact key (11 pairs #32896562), still red; #1148 is merged and did not close it; re-keyed 2026-11-29 to 17 pairs: the 37 mysql rows that had no delivery now declare one and join the batch grid, and 6 of them end in the same check-exit-0, run-exit-5 split (RIVET_SOURCE_VALUE_UNREPRESENTABLE), measured on the live stand with the PR build; measured 2026-11-29 on a Postgres-state stand (RIVET_GATE_STATE_URL postgres 127.0.0.1:5433), the key is the digest of the real Results whose pair names keep their spaces, a hash of the printed verdict lines (spaces turned to underscores) reads #547c697a; the pairs: BIGINT UNSIGNED and BIGINT to decimal(18,4) and decimal(9,2), BINARY(4) and BLOB to text, CHAR(36) to uuid, DECIMAL(10,2) UNSIGNED and DECIMAL(10,2) to decimal(9,2), DECIMAL(18,2) to decimal(18,4) and decimal(9,2), DECIMAL(65,0) to decimal(60,10), INT UNSIGNED, INT and MEDIUMINT UNSIGNED to decimal(9,2); the class is unchanged; re-keyed 2026-12-03 from 17 to 15 pairs #bf9b631f: BINARY(4) and BLOB to json left them, #1300 moved that refusal to a check refusal (RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH), so check and run agree on those two pairs; the other 15 are unchanged; measured twice on main f30f3814 with its release binary on the live stand; closes with the same check decision; re-review 2026-12-15; re-keyed 2026-12-03 from 15 to 30 pairs #61c6359e: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the added pairs are the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES),
    KnownRed("no_silent_null[oracle] full: CHECK_RUN_SPLIT over 17 source->override pairs #fdde23bd",
             "2026-11-19: full tier, PR-PRECHECK: check exits 0 and run refuses with RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads no values; the DATE and TIMESTAMP(9) to date pairs end in RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1) and flap between check refusing (no red) and check exit 0, so the count may read 2 lower and the digest shift; the format and unmapped-column refusals are decided by check, plan and doctor since 2026-11-19 and no pair of them remains; open, closes when check decides a value-dependent refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-22 to 17 pairs on the release binary of 4f6638cb: NUMBER to float8 and NUMBER, DATE and TIMESTAMP to the ns types joined them; a date pair that flaps adds to the count and is re-keyed when it shows; 2026-11-22: check's one-row probe has no ORDER BY, so one binary reports a different pair set from run to run: the main run of 450a534d printed 17 pairs (#fdde23bd) and the run on the float8 grader branch 6 (#96a3fe45), the 13 pairs NUMBER to float8 and decimal, DATE and TIMESTAMP to the ns types, NUMBER(9) to int2 left it because check refused them that time, and DATE and TIMESTAMP(9) to date joined it; closes when check decides a value-dependent refusal the same way on every run 2026-11-22: the run on 4eb6403b (PR 1149 merge sha) printed 16 pairs (#66641e4d), the 17-pair set without NUMBER(38,10) to float8, the same one-row probe flap without ORDER BY; not measured on a main binary; closes with the date_days recode and the check probe (C3); re-keyed 2026-11-24 by class with its smoke twin: the same one-row probe flap, so the class holds whatever pair set a run reports (the observed sets stay named here, no longer as alts); reviewed 2026-11-28 on main cfefd496: the smoke and the full stage on the live stand printed this class, 18 pairs #f7fe14f2 on both stages (this key held 17), still red; the class holds whatever pair set a run reports; re-review 2026-12-15",
             _EXPIRES,
             by_class=True),
    KnownRed("no_silent_null[postgres] full: CHECK_RUN_SPLIT over 33 source->override pairs #a3fc678e",
             "2026-11-19: full tier, PR-PRECHECK: check exits 0 and run refuses with RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check; the format and unmapped-column refusals are decided by check, plan and doctor since 2026-11-19 and no pair of them remains; open, closes when check decides a value-dependent refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-19 to the pairs left on the branch build; reviewed 2026-11-22 on main 1606571b: seen on the smoke and the full stage, one run each (digest #75e0db83); #1148 may close it; reviewed 2026-11-28 on main cfefd496: the smoke and the full stage on the live stand printed this exact key (4 pairs #75e0db83), still red; #1148 is merged and did not close it; re-keyed 2026-11-29 from 4 to 14 pairs: the 10 added pairs are the rows the postgres matrix-only change now delivers (INTEGER, OID, rivet_posint, NUMERIC(38,x)) and fail the same way, check exit 0 and run exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE, measured on a throwaway postgres on devbox; re-review 2026-12-15; re-keyed 2026-12-03 from 14 to 33 pairs #a3fc678e: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the added pairs are the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES),
    KnownRed("no_silent_null_cdc[mssql]: CHECK_RUN_SPLIT over 6 source->override pairs #4308e075",
             "2026-11-19: CDC leg, PR-PRECHECK: check exits 0 and run refuses RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check; open, closes when check decides the remaining refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-21 from two release-binary runs on 4b389582 over the pairs left once the grid stopped grading group-mates of a refused column and format refusals as stream failures; reviewed 2026-11-22 on main 1606571b: cdc stage on the live stand printed this exact key (35 pairs), still red; reviewed 2026-11-28 on main cfefd496: the cdc stage on the live stand printed this exact key (35 pairs), still red; re-measured 2026-11-28 on the PR build (live stand, release binary of 8ee7cb4a, product code unchanged): 40 pairs over 138 cells, every cell CHECK_RUN_SPLIT; main with the same binary reads 38 pairs over 134 cells, and the two added pairs are the DATETIMEOFFSET to timestamp and timestamp_tz fine-fraction units on the added and type_changed legs (4 cells, RIVET_SOURCE_CDC_PREREQUISITE, the same refusal as every other unit on those legs); closes with the same check decision; re-review 2026-12-15; keyed by class 2026-11-29: the delivered columns add pairs on the added and type_changed legs, so the pair count grows with the ledger, same cause; measured on the live stand with the release binary of 388d352a1: 72 pairs #8d01f621 over 264 CHECK_RUN_SPLIT cells and the 6 SILENT_NULL cells of the entry below; re-keyed 2026-11-30 from 72 to 2 pairs #04533e41 over 10 CHECK_RUN_SPLIT cells, all RIVET_SOURCE_VALUE_UNREPRESENTABLE (BIGINT to decimal(18,4) and decimal(9,2) on the data legs, a value refusal that belongs to the run): check and doctor now ask the stream's prerequisites the run asks, so the 250 RIVET_SOURCE_CDC_PREREQUISITE cells on the added and type_changed legs are a stop check reports alike, graded by the grid as the contract (a capture instance keeps the columns it was enabled over; the stop names the re-enable remedy); measured on the live stand with the release binary of the PR build; re-keyed 2026-12-02 from 2 to 5 pairs #80330756 over 26 CHECK_RUN_SPLIT cells on the merged head 8d51a80f (PASS 1787, SILENT_NULL 0, CDC_VERDICT_DIFFERS 0): the 8 cells of the 2 BIGINT pairs, and the 18 cells of TEXT, NTEXT and IMAGE (system_type_id 35, 99, 34; every stream leg in csv and parquet) where check exits 0 and run exits 1 RIVET_SOURCE_CDC_PREREQUISITE: since #1295 the run refuses a delete row whose columns include text, ntext or image (refuse_legacy_lob_delete, src/source/mssql/cdc.rs), so the refusal comes only when a delete row arrives and check does not signal it yet (the 6 SILENT_NULL cells of the deleted #1d290db3 entry are these refusals now); the removed DDL leg is the contract stop like added and type_changed, since the grid's legs share one table that keeps nsn_add; closes with a check-side WARN or coded report line for these columns, not a hard refusal, so insert-only tables are not over-refused; re-review 2026-12-15; re-keyed 2026-12-03 from 5 to 6 pairs #4308e075: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the added pairs are the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES,
             by_class=True),
    KnownRed("no_silent_null_cdc[mysql]: CHECK_RUN_SPLIT over 3 source->override pairs #67acf419",
             "2026-11-19: CDC leg, PR-PRECHECK: check exits 0 and run refuses by code (RIVET_SOURCE_CDC_PREREQUISITE on the MINIMAL and NOBLOB row-image legs, a prerequisite the stream reads from the server at run time, and RIVET_SOURCE_VALUE_UNREPRESENTABLE, exit 5, because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check); the format, unmapped-column and declared-type refusals of the pending baseline leg are decided by check and doctor since 2026-11-19 and no pair of them remains; open, closes when check decides the remaining refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-22 to 39 pairs: DECIMAL(18,2) to float8 left them, check reports it lossy and names RIVET_SOURCE_VALUE_UNREPRESENTABLE, which the matrix reads as a stated refusal; reviewed 2026-11-22 on main 1606571b: cdc stage on the live stand printed this exact key (39 pairs), still red; re-keyed 2026-11-24 to 47 pairs: the 8 MySQL spatial types are delivered as hex_wkb and join the MINIMAL and NOBLOB row-image prerequisite split like every other type, measured on the live stand with the PR #1230 build; reviewed 2026-11-28 on main cfefd496: the cdc stage on the live stand printed this exact key (47 pairs), still red; re-keyed 2026-11-29 to 84 pairs: the 37 mysql rows that had no delivery now declare one and join the CDC grid, and each of them adds the same MINIMAL and NOBLOB row-image prerequisite split (47 pairs plus 37), measured on the live stand with the PR build; measured 2026-11-29 on a Postgres-state stand (RIVET_GATE_STATE_URL postgres 127.0.0.1:5433), the key is the digest of the real Results whose pair names keep their spaces, a hash of the printed verdict lines (spaces turned to underscores) reads #cef5e8bc; the pairs: 82 `<type>->none` pairs, one per MySQL type of the grid, plus DECIMAL(18,2) to decimal(18,4) and decimal(9,2); the class is unchanged; re-keyed 2026-11-30 to 2 pairs: check and doctor now refuse a server at binlog_row_image MINIMAL or NOBLOB with RIVET_SOURCE_CDC_PREREQUISITE through the one function run asks (PR for #912 #918 #1273), so the 82 `<type>->none` pairs left; the 2 that remain are DECIMAL(18,2) to decimal(18,4) and decimal(9,2), the run-only RIVET_SOURCE_VALUE_UNREPRESENTABLE value refusal (CP11), re-derived 2026-12-01 from a real run after the grid held binlog_row_image at the GLOBAL scope the product check reads (it set the session image before, which the check cannot see): 3311 PASS (1421 delivered, 1890 declared stops on the MINIMAL and NOBLOB legs), 14 RED = these 2 pairs x 7 cdc legs, printed key #748fc529 on the live stand with the PR build; re-review 2026-12-15; re-keyed 2026-12-03 from 2 to 3 pairs #67acf419: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the added pairs are the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES),
    KnownRed("no_silent_null_cdc[oracle]: CHECK_RUN_SPLIT over 11 source->override pairs #7ce2538a",
             "2026-11-23: CDC leg, PR-PRECHECK: check exits 0 and run refuses RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check; measured on the live stand with the PR #1191 build: 8 pairs over 7 cdc legs (DATE to timestamp_ns and timestamp_tz_ns, NUMBER(9) to decimal(9,2) and int2, NUMBER to decimal(18,4), decimal(38,10), decimal(9,2) and float8), no WIRE_MISMATCH split left (an override the planner could not admit for want of a connection is refused RIVET_SOURCE_CONNECT_FAILED); keyed by its class, any pair count; accepted 2026-11-12: 0.33 ships it as a known issue; closes with the CHECK_RUN_SPLIT value-refusal regrade (CP11); reviewed 2026-11-28 on main cfefd496: the cdc stage on the live stand printed the class with 8 pairs #055acc71 (this key held 40; the 8 pairs are the 7 legs named above), still red; re-keyed 2026-12-02 from 40 to the pairs the head 915e9b24 grid run printed: 9 pairs #a17c7329 (RED 41) on the first run and 11 pairs #bf7bc813 (RED 46) on the second, all CHECK_RUN_SPLIT, CDC_VERDICT_DIFFERS 0; the probe has no ORDER BY, so the class holds whatever pair set a run reports; re-review 2026-12-15; re-keyed 2026-12-03 from 11 to 11 pairs #7ce2538a: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the pair set was re-keyed (count 11 to 11) at the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES,
             by_class=True),
    KnownRed("no_silent_null_cdc[postgres]: CHECK_RUN_SPLIT over 3 source->override pairs #f9589326",
             "2026-11-19: CDC leg, PR-PRECHECK: check exits 0 and run refuses by code (RIVET_SOURCE_VALUE_UNREPRESENTABLE, exit 5, because check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check); the format, unmapped-column and declared-type refusals of the pending baseline leg are decided by check and doctor since 2026-11-19 and no pair of them remains; open, closes when check decides the remaining refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-19 to the pairs left on the branch build; reviewed 2026-11-22 on main 1606571b: cdc stage on the live stand printed this exact key (2 pairs), still red; reviewed 2026-11-28 on main cfefd496: the cdc stage on the live stand printed this exact key (2 pairs), still red; re-review 2026-12-15; re-keyed 2026-12-03 from 2 to 3 pairs #f9589326: PR #1257 makes a json override refuse text that is not JSON at run (a value refusal, exit 5 RIVET_SOURCE_VALUE_UNREPRESENTABLE) and check reads the first row through the wire-mismatch probe (first_row_probe_sql LIMIT 1, refuse_override_wire_mismatch; is_probe_refusal forwards SOURCE_VALUE_UNREPRESENTABLE from the converter), but refuse_non_json is not called in FirstBatchProbe::on_batch, so a non-JSON value is refused at run, not at check, so the added pairs are the same CHECK_RUN_SPLIT (owner decision 2026-11-22); measured on the live stand with the release binary of the merged head 49747fae; closes with the same check decision",
             _EXPIRES),
    KnownRed("no_silent_null_load[mssql]: CHECK_RUN_SPLIT over 9 source->override pairs #4200474c",
             "2026-11-10: ClickHouse load leg, PR-PRECHECK: check exits 0 and run refuses by code (RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE, RIVET_LOAD_WAREHOUSE_REJECTED, RIVET_SOURCE_QUERY_FAILED, RIVET_SOURCE_VALUE_UNREPRESENTABLE, RIVET_TYPE_UNSAFE_MAPPING) because check reads neither the values nor the format; open, closes when check refuses the same pair; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-measured 2026-11-17: the ledger-driven matrix restored the check-vs-run comparison and re-keyed the pairs to the ledger rows; re-keyed 2026-11-22 from the load stage on the live stand with the release binary of main 1606571b, one run: 13 pairs (was 15, which no run had measured: the matrix raised ConversionException on the nanosecond timestamp read until this change), the class is the same; re-keyed 2026-11-22 to 9 pairs: the extract-stage refusals (NCHAR(10), NTEXT, NVARCHAR(20), NVARCHAR(MAX), RIVET_SOURCE_QUERY_FAILED) are graded at their own cell and no longer counted under the load key; the 15-pair alt is dropped, no run measured it; reviewed 2026-11-28 on main cfefd496: the load stage on the live stand printed this exact key (9 pairs), still red; re-measured 2026-11-29 with the release binary of 388d352a1 on duck and ClickHouse: 9 pairs #4200474c, the 26 promoted rows add none; re-review 2026-12-15",
             _EXPIRES),
    KnownRed("no_silent_null_load[mysql]: CHECK_RUN_SPLIT over 4 source->override pairs #42cebd89",
             "2026-11-10: ClickHouse load leg, PR-PRECHECK: check exits 0 and run refuses by code (RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE, RIVET_LOAD_WAREHOUSE_REJECTED, RIVET_SOURCE_VALUE_UNREPRESENTABLE, RIVET_TYPE_UNSAFE_MAPPING) because check reads neither the values nor the format; open, closes when check refuses the same pair; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-measured 2026-11-17: the ledger-driven matrix restored the check-vs-run comparison and re-keyed the pairs to the ledger rows; re-keyed 2026-11-22 from the load stage on the live stand of main 1606571b, one run: 6 pairs (was 16), the class is the same; re-keyed 2026-11-22 to 4 pairs on the live stand of 0cd3a1c2: BOOLEAN and TINYINT(1) UNSIGNED end in an extract-stage RIVET_SOURCE_VALUE_UNREPRESENTABLE, graded at their own cells and no longer counted under the load key; reviewed 2026-11-28 on main cfefd496: the load stage on the live stand printed this exact key (4 pairs), still red; re-review 2026-12-15",
             _EXPIRES),
    KnownRed("no_silent_null_load[oracle]: CHECK_RUN_SPLIT over 8 source->override pairs #e69fe066",
             "2026-11-10: ClickHouse load leg, PR-PRECHECK: check exits 0 and run refuses by code (RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE) because check reads neither the values nor the format; open, closes when check refuses the same pair; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-measured 2026-11-17: the ledger-driven matrix restored the check-vs-run comparison and re-keyed the pairs to the ledger rows; re-keyed 2026-11-22 from the load stage on the live stand of main 1606571b, one run: 11 pairs (was 8; the Oracle pair set flaps between runs because check's one-row probe has no ORDER BY); re-keyed 2026-11-22 to the 8 load-stage pairs: the extract-stage refusals (FLOAT(10), INTERVAL DAY(9) TO SECOND(9), NUMBER) are graded at their own cell and no longer counted under the load key, the 11-pair set minus them is the 8-pair alt it replaces; re-keyed 2026-11-24 by class (#1220): the 7-pair set #c2f5d4cb, DATE and TIMESTAMP(0), (3), (6), the two zoned TIMESTAMP(0) and (6) and the TIMESTAMP(6) WITH LOCAL TIME ZONE, measured three times in a row with the release binary of main 65586b63 on the live stand (duck and clickhouse targets) and printed on the hosted slice 0 (run 45328713775 and run 45329613317, job 138227559112), is the same check-probe flap without ORDER BY, covered by the class, so it has no alt; the hosted run 45329613317 also printed REFUSAL_GONE over 1 pair (#cbb1c851), a pair the ledger expects refused that was delivered that time, seen once and not reproduced on the stand, cause not examined; this REFUSAL_GONE set is the one alt; closes when check refuses the same pair; reviewed 2026-11-28 on main cfefd496: the load stage on the live stand printed the class with 7 pairs #c2f5d4cb (this key held 8) and no REFUSAL_GONE set, which stays as the alt until a run is shown not to flap, still red; re-review 2026-12-15",
             _EXPIRES,
             ("no_silent_null_load[oracle]: REFUSAL_GONE over 1 source->override pairs #cbb1c851",),
             by_class=True),
    KnownRed("ab-diff[keyset_parallel]: DIFFERS from the previous release in files, manifest.fingerp, manifest.part_co, manifest.fingerprints[len], manifest.fingerprints[0], manifest.part_count — an observable behaviour change; it needs a verdict (intended and changelogged, or a regression)",
             "2026-11-24: ab-diff against the previous release: the parallel keyset export (chunk_by_key, chunk_size 5000, parallel 4, 50000 rows) writes 64 parts where 0.33.0 wrote 12; rows read back by DuckDB are identical (50000), exit 0 on both; the cause is the recut of #1125 (an integer or uuid key takes the seek and recut path at any table size, so the ranges are cut by density instead of by exact row percentiles), changelogged in changelog.d/keyset-uuid-recut.md; a run crashed by the previous release is resumed by this build with no duplicate and no lost row (50000 rows, 50000 distinct ids, manifest success), as it is by each release alone, measured 2026-11-24 on the live stand; intended by #1125, recorded 2026-11-24; closes when 0.34.0 is the previous release the ab-diff compares against, or when the part count is graded as intended; reviewed 2026-11-28 on main cfefd496: the ab-diff stage on the live stand against the v0.33.0 binary printed this exact key, still red; re-review 2026-12-15",
             _EXPIRES),
    KnownRed("ab-diff: 8 scenarios compared, 1 DIFFER (keyset_parallel) — see the rows above",
             "2026-11-24: the count row of the ab-diff stage that reports the keyset_parallel part-count difference of the entry above; closes with it; reviewed 2026-11-28 on main cfefd496: the ab-diff stage on the live stand against the v0.33.0 binary printed this exact count row, still red; re-review 2026-12-15",
             _EXPIRES),
    KnownRed("no_silent_null_load[postgres]: CHECK_RUN_SPLIT over 25 source->override pairs #8bc29914",
             "2026-11-10: ClickHouse load leg, PR-PRECHECK: check exits 0 and run refuses by code (RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE, RIVET_LOAD_WAREHOUSE_REJECTED, RIVET_SOURCE_VALUE_UNREPRESENTABLE, RIVET_TYPE_UNSAFE_MAPPING) because check reads neither the values nor the format; open, closes when check refuses the same pair; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-measured 2026-11-17: the ledger-driven matrix restored the check-vs-run comparison and re-keyed the pairs to the ledger rows; re-keyed 2026-11-22 from the load stage on the live stand of main 1606571b, one run: 8 pairs (was 57), the class is the same (check exits 0, run refuses by code); re-keyed 2026-11-22 on the branch of the NULL-array refusal merged with main 5d019fc5, one like-for-like run (postgres, duck and clickhouse targets, release build): 25 pairs, main's 6 plus the 19 array types added (BIGINT[] BOOLEAN[] BYTEA[] CHAR(5)[] DOUBLE PRECISION[] INTEGER[] INTERVAL[] JSONB[] JSON[] OID[] REAL[] SMALLINT[] TEXT[] TIMESTAMPTZ[] TIMESTAMP[] TIME[] UUID[] VARCHAR(10)[] rivet_status[]), where run now refuses a NULL array by RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE and check cannot see values, the same class as the 6; the 19 are the 20 pairs of the retired DEFECT_PG_NULL_LIST_EMPTY_CH key minus DATE[], which is already among the 6; owner decided 2026-11-22 that a value refusal belongs to run (ADR-0038 CP11) and I3 is limited to config, catalog and server decisions, so the entry closes with the ADR-0040 I3 edit that grades value refusals as accepted; reviewed 2026-11-28 on main cfefd496: the load stage on the live stand printed this exact key (25 pairs), still red; re-review 2026-12-15",
             _EXPIRES),
    KnownRed("byte-identical[mysql/full]: 1 of 1 parts differ in bytes",
             "2026-11-24: v0.33.0 against this binary, same rows, same init config: the part's bytes differ and nothing else does; the Arrow field metadata of every MySQL date, datetime and timestamp column reads rivet.fidelity compatible where v0.33.0 wrote exact (#1084, see #994, changelog.d/fix-994-zero-date-fidelity-and-counts.md, a declared Behaviour change); the rows, the Parquet schema and the column statistics are equal, which is why the stamped cells pass; measured 2026-11-24 on a v0.33.0 release binary and a debug build of main 65586b63 over the gate's own 250000-row seed; open, closes when the release the gate grades against carries #1084: the cell passes and the entry is removed; reviewed 2026-11-28 on main cfefd496: the bytes stage on the live stand against the v0.33.0 binary printed both keys (full 1 of 1, chunked 3 of 3), still red; re-review 2026-12-15",
             _EXPIRES,
             ("byte-identical[mysql/chunked]: 3 of 3 parts differ in bytes",)),
    KnownRed("byte-identical[mssql/full]: 1 of 1 parts differ in bytes",
             "2026-11-24: v0.33.0 against this binary, same rows, same init config: a DATETIME2(7) column is Timestamp(ns) where v0.33.0 wrote Timestamp(us), so the part's bytes differ and the stamped cells read updated_at as TIMESTAMP_NS against TIMESTAMP (#1083, ADR-0038 CP1, changelog.d/mssql-datetime2-7-nanoseconds.md, a declared Behaviour change that keeps the 100 ns tick the old type dropped); datetime2(0..6), datetime and smalldatetime are unchanged; measured 2026-11-24 on a v0.33.0 release binary and a debug build of main 65586b63 over the gate's own 250000-row seed; open, closes when the release the gate grades against carries #1083: the cells pass and the entry is removed; reviewed 2026-11-28 on main cfefd496: the bytes stage on the live stand against the v0.33.0 binary printed all four keys, still red; re-review 2026-12-15",
             _EXPIRES,
             ("byte-identical[mssql/chunked]: 3 of 3 parts differ in bytes",
              "byte-identical[mssql/full_as_init_writes_it]: the schemas differ: previous [('id', 'BIGINT'), ('v', 'BIGINT'), ('updated_at', 'TIMESTAMP'), ('_rivet_exported_at', 'TIMESTAMP WITH TIME ZONE'), ('_rivet_row_hash', 'BIGINT')], this [('id', 'BIGINT'), ('v', 'BIGINT'), ('updated_at', 'TIMESTAMP_NS'), ('_rivet_exported_at', 'TIMESTAMP WITH TIME ZONE'), ('_rivet_row_hash', 'BIGINT')]",
              "byte-identical[mssql/chunked_as_init_writes_it]: the schemas differ: previous [('id', 'BIGINT'), ('v', 'BIGINT'), ('updated_at', 'TIMESTAMP'), ('_rivet_exported_at', 'TIMESTAMP WITH TIME ZONE'), ('_rivet_row_hash', 'BIGINT')], this [('id', 'BIGINT'), ('v', 'BIGINT'), ('updated_at', 'TIMESTAMP_NS'), ('_rivet_exported_at', 'TIMESTAMP WITH TIME ZONE'), ('_rivet_row_hash', 'BIGINT')]")),
    KnownRed("byte-identical[mongo/full]: 1 of 1 parts differ in bytes",
             "2026-11-24: v0.33.0 against this binary, same documents, same init config: the part's bytes differ and nothing else does; the flat _id column of a collection holding int keys is labelled rivet.native_type number (int, long, double or decimal) with rivet.fidelity logical_string where v0.33.0 wrote objectid and exact (#1045, see #996, changelog.d/fix-996-mongo-flat-id-label.md, a declared Behaviour change); the value of every cell and the column's Arrow type are unchanged, which is why the stamped cell passes; measured 2026-11-24 on a v0.33.0 release binary and a debug build of main 65586b63 over the gate's own 250000-document seed; open, closes when the release the gate grades against carries #1045: the cell passes and the entry is removed; reviewed 2026-11-28 on main cfefd496: the bytes stage on the live stand against the v0.33.0 binary printed this exact key, still red; re-review 2026-12-15",
             _EXPIRES),
    KnownRed(nightly_key("refusal_names_true_cause", "source", "named"),
             "2026-11-14: #917, the nightly refusal-names-true-cause part: refusals stay uncoded, name the wrong cause or a remedy flag that does not exist; open, closes with the fix of #917; reviewed 2026-11-28 on main cfefd496: nightly run 46123315079 printed exactly these 4 red classes (Gate parts verdict refusal-names-true-cause KNOWN 4, new 0): source|named (21 source/RIVET_VERIFY_* named in src and in neither errors.md nor codes::ALL), reader|the (metrics, metrics_json and journal name RIVET_SOURCE_CONNECT_FAILED, TABLE_NOT_FOUND or COLLECTION_NOT_FOUND where the reader does not, 15 rows offline and 15 live), word|printed (mysql max_execution_time prints RIVET_SOURCE_STATEMENT_TIMEOUT where TABLE_NOT_FOUND was injected), wording|remedy (RIVET_STATE_CHUNK_CHECKPOINT_GONE leads with a bare retry on exit 5); the 8 classes this entry held before (cause|uncoded, cmd|printed, cmd|uncoded, decoy|uncoded, field|uncoded, guard|printed, remedy|remedy, site|remedy) printed green and are removed so that a regression in them is a new red; re-review 2026-12-15",
             _EXPIRES,
             alt=tuple(nightly_key("refusal_names_true_cause", kind, cause) for kind, cause in (
                 ("reader", "the"), ("word", "printed"), ("wording", "remedy")))),
    _open("live_cdc::open_defect_a_pg_timestamp_declared_text_is_one_verdict_on_batch_and_the_stream",
          "batch and the stream disagree on a timestamp declared text: batch delivered, stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
          "2026-11-25: a PostgreSQL timestamp declared `text` is delivered by batch as the server's text (2024-02-29 13:14:15.5) while the stream writes chrono's text (2024-02-29 13:14:15.500); every CDC export (a pending baseline, a baseline already done and a stream-only export) refuses the declaration by RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH so one `__changes` never holds both spellings, while batch still delivers; closes when the stream writes the server's text; found in #1162, narrowed by the value-refusal text remedy; the ledger horizon is shared, so the entry is renewed with it; reviewed 2026-11-30 on the #1275 branch: the open-defects grader ran the cell on the live stand, printed this symptom, 1 as recorded; re-review 2026-12-15"),
    _open("live_cdc::open_defect_a_mysql_zero_datetime_declared_text_is_the_batch_text_on_the_stream",
          "assertion `left == right` failed: a zero datetime declared text reads differently on the stream and on batch",
          "2026-11-22: a MySQL `0000-00-00 00:00:00` declared `text` is `0000-00-00 00:00:00.000000` on batch and NULL on the stream; closes when the stream writes the batch text; found in #1162, not fixed there; the ledger horizon is shared, so the entry is renewed with it; reviewed 2026-11-28 on main cfefd496: make open-defects on the live stand ran the cell and printed this symptom, still red; re-review 2026-12-15"),
    _open("live_cdc_oracledb::open_defect_an_oracle_julian_date_declared_text_is_delivered_by_the_stream_as_batch_delivers_it",
          "stream was refused: refused[RIVET_SOURCE_CDC_CELL_UNSUPPORTED exit 5]",
          "2026-11-22: an Oracle DATE only the Julian calendar holds (1500-02-29) declared `text` is delivered by batch and refused by the stream; closes when the stream delivers the text batch delivers; found in #1162, not fixed there; the ledger horizon is shared, so the entry is renewed with it; reviewed 2026-11-28 on main cfefd496: make open-defects on the live stand ran the cell and printed this symptom, still red; re-review 2026-12-15"),
    _open("check_override_wire::open_defect_a_mysql_null_literal_column_is_refused_by_check_like_the_run",
          "refusal contract: the invocation ended with success (exit 0), expected [RIVET_TYPE_UNSAFE_MAPPING] (exit 1)",
          "2026-11-24: `SELECT NULL AS g` reads as binary through check's derived-table probe and as wire type NULL through the run, which refuses RIVET_TYPE_UNSAFE_MAPPING; closes when check reads the wire type the run reads; found in the MySQL spatial change, not fixed there; the ledger horizon is shared, so the entry is renewed with it; reviewed 2026-11-28 on main cfefd496: make open-defects on the live stand ran the cell and printed this symptom, still red; re-review 2026-12-15"),
)


def cells(entries: tuple[KnownRed, ...] | None = None) -> dict[str, KnownRed]:
    """The live-cell entries of the ledger (or of `entries`) by cell (`module::test`)."""
    return {c: k for k in (KNOWN_RED if entries is None else entries) if (c := cell_of(k.match))}


def nightly_classes(entries: tuple[KnownRed, ...] | None = None) -> dict[str, KnownRed]:
    """Every red class the ledger (or `entries`) acknowledges: its live cells by name, its own `nightly[...]` entries and the per-cell-set entries of the gate, cut to (matrix, engine, cause)."""
    entries = KNOWN_RED if entries is None else entries
    out: dict[str, KnownRed] = dict(cells(entries))
    for k in entries:
        for key in k.keys():
            if _NIGHTLY_KEY.match(key):
                out[key] = k
            elif m := _GATE_CLASS.match(key):
                out[nightly_key(m["matrix"], m["kind"], m["cause"])] = k
    return out


def lane_of(key: str) -> str:
    """The run that grades a failure message: the nightly workflow for a `nightly[...]` class, the weekly island for the full tier, the offline CLI test for the offline tier, else the per-run gate."""
    if _NIGHTLY_KEY.match(key):
        return NIGHTLY
    if _ISLAND_TIER.search(key):
        return ISLAND
    return OFFLINE if _OFFLINE_TIER.search(key) else GATE


def owed_by(k: KnownRed, lane: str) -> bool:
    """Whether a full run of `lane` must see this entry fire: one of its messages is graded by that lane."""
    return any(lane_of(key) == lane for key in k.keys())


def unframed(msg: str) -> str:
    """The failure text of a live-cell message `<label> FAILED · <cell> — <why> (see <log>)`, else `msg`."""
    head, sep, rest = msg.partition(" FAILED · ")
    return rest.rpartition(" (see ")[0] or rest if sep else msg


def cell_of(line: str) -> str | None:
    """The `module::test` of a live-cell failure line or ledger message (`<label> FAILED · <cell> — <why>`), else None; the head of `<why>` is never read."""
    m = _CELL.match(unframed(line).strip())
    return m["cell"] if m else None


def cell_key(msg: str) -> str:
    """The identity of a red message across runs and slices: its live cell, else the message cut before ` over ` (its count and digest change per run)."""
    return cell_of(msg) or msg.partition(" over ")[0]


def _of_class(msg: str, k: KnownRed) -> bool:
    """Whether `msg` is a per-cell-set message of the class `k` is keyed by, whatever its pair count and digest."""
    head, sep, _ = msg.partition(" over ")
    return bool(sep) and head == k.match.partition(" over ")[0]


def match(msg: str, today: _dt.date | None = None) -> tuple[KnownRed | None, bool]:
    """The entry `msg` matches and whether it is still in date."""
    today = today or _dt.date.today()
    for k in KNOWN_RED:
        if msg in k.keys() or unframed(msg) in k.keys() or (k.by_class and _of_class(msg, k)):
            return k, today <= _dt.date.fromisoformat(k.expires)
    return None, False


def problems(entries: tuple[KnownRed, ...] | None = None) -> list[str]:
    """Entries with an empty match, a reason that carries no ISO date, or an expiry that is not a date."""
    out = []
    for k in KNOWN_RED if entries is None else entries:
        name = k.match[:80] or "<empty match>"
        if not k.match.strip():
            out.append(f"{name}: empty match")
        if k.by_class and " over " not in k.match:
            out.append(f"{name}: keyed by class but not a per-cell-set message")
        if not _DATED.search(k.reason):
            out.append(f"{name}: the reason carries no date (YYYY-MM-DD)")
        try:
            _dt.date.fromisoformat(k.expires)
        except ValueError:
            out.append(f"{name}: expiry {k.expires!r} is not a date")
    return out


def self_test() -> int:
    """Each rule of [`problems`] goes RED on the entry it exists for and stays green on a dated one."""
    ok = KnownRed("m::open_defect_x — boom", "X-1 (2026-11-04): why; closes with fix/x", "2026-11-15")
    assert problems((ok,)) == [], problems((ok,))
    assert problems((KnownRed("m", "why; closes with fix/x", "2026-11-15"),)), "an undated reason must fail"
    assert problems((KnownRed("m", "opened 2026-13-40", "2026-11-15"),)), "a date that is no date must fail"
    assert problems((KnownRed(" ", "2026-11-04 why", "2026-11-15"),)), "an empty match must fail"
    assert problems((KnownRed("m", "2026-11-04 why", "soon"),)), "an expiry that is no date must fail"
    assert problems((KnownRed("m::t — boom", "2026-11-04 why", "2026-11-15", by_class=True),)), "a class key needs a per-cell-set message"
    assert problems() == [], "the ledger itself must be clean"
    cls = KnownRed("no_silent_null_cdc[e]: CHECK_RUN_SPLIT over 4 source->override pairs #aa", "2026-11-21: x", "2026-11-22", by_class=True)
    exact = KnownRed(cls.match, cls.reason, cls.expires)
    other = "no_silent_null_cdc[e]: CHECK_RUN_SPLIT over 9 source->override pairs #bb"
    assert _of_class(other, cls) and _of_class(cls.match, cls), "a class entry matches any pair count and digest of its class"
    for near in ("no_silent_null_cdc[f]: CHECK_RUN_SPLIT over 9 pairs #bb", "no_silent_null_cdc[e]: WRONG_VALUE over 9 pairs #bb", "no_silent_null[e] full: CHECK_RUN_SPLIT over 9 pairs #bb", "no_silent_null_cdc[e]: CHECK_RUN_SPLIT"):
        assert not _of_class(near, cls), f"a class entry never covers another engine, cause or scenario: {near}"
    day = _dt.date(2026, 11, 21)
    assert match("no_silent_null_cdc[oracle]: CHECK_RUN_SPLIT over 17 source->override pairs #2b19b3e8", day)[1], "the oracle CDC class holds whatever pair set a run reports"
    assert match("no_silent_null_cdc[oracle]: WRONG_VALUE over 17 source->override pairs #2b19b3e8", day)[0] is None and match("no_silent_null_cdc[mysql]: CHECK_RUN_SPLIT over 41 source->override pairs #2b19b3e8", day)[0] is None, \
        "a class entry holds its own engine and cause only"
    mssql_cdc = "no_silent_null_cdc[mssql]: CHECK_RUN_SPLIT over {} source->override pairs #{}"
    assert match(mssql_cdc.format(40, "ea596364"), day)[1] and match(mssql_cdc.format(68, "deadbeef"), day)[1], "the mssql CDC class holds whatever pair set a run reports"
    assert exact.by_class is False and not any(k.by_class and " over " not in k.match for k in KNOWN_RED)
    own = nightly_key("refusal_names_true_cause", "source", "named")
    assert lane_of(own) == NIGHTLY and not any(owed_by(k, lane) for k in KNOWN_RED if own in k.keys() for lane in (GATE, ISLAND, OFFLINE)), \
        "a nightly class is owed by no gate run: a full gate would block on it"
    cut = nightly_classes()
    assert nightly_key("no_silent_null", "mysql", "CHECK_RUN_SPLIT") in cut and nightly_key("no_silent_null", "oracle", "CHECK_RUN_SPLIT") in cut, \
        "a gate entry is cut to its (matrix, engine, cause) class"
    from .property_no_silent_null import Result, failure_message
    rs = [Result("mysql/a->b/full/parquet", "x")]
    for scenario, tier in (("no_silent_null", "smoke"), ("no_silent_null", "full"), ("no_silent_null_load", ""), ("no_silent_null_cdc", ""), ("no_silent_null_load_cloud", "")):
        msg = failure_message("mysql", "CHECK_RUN_SPLIT", rs, scenario, tier)
        assert nightly_key(scenario, "mysql", "CHECK_RUN_SPLIT") in nightly_classes((KnownRed(msg, "2026-11-19: x", _EXPIRES),)), f"a producer line is cut to its class: {msg}"
    assert all(nightly_classes((k,)) for k in KNOWN_RED if " over " in k.match), "every per-cell-set entry of the ledger is cut to a class"
    held = KnownRed("m::open_defect_x — boom", "2026-11-16: why", "2026-11-22")
    assert cells((held,)) == {"m::open_defect_x": held} == nightly_classes((held,)), "a live-cell entry is held under its cell"
    framed = "audit suspects FAILED · m::t — [2026-11-16T00:13:32Z WARN rivet::config::source] inline `url:` plaintext password (see log)"
    assert cell_of(framed) == "m::t" == cell_of("m::t — boom") == cell_key(framed), "the cell is read before the head, whatever warning heads it"
    assert cell_of("no_silent_null[mysql] smoke: SILENT_NULL over 3 pairs #ab") is None and cell_of("x FAILED · no cell here") is None
    assert cell_key("no_silent_null[mysql] smoke: SILENT_NULL over 3 pairs #ab") == cell_key("no_silent_null[mysql] smoke: SILENT_NULL over 9 pairs #cd"), \
        "a gate class keeps its key when its count and digest change"
    _byte_identical_keys_are_the_stage_messages()
    _class_entries_hold_the_stage_messages()
    print("known_red self-test: ok")
    return 0


def _byte_identical_keys_are_the_stage_messages() -> None:
    """Every `byte-identical[...]` key of the ledger is a message the stage prints, built from its own graders."""
    from .guarantees import Stamped, parts_differ, stamped_differ

    held = {k for e in KNOWN_RED for k in e.keys() if k.startswith("byte-identical[")}
    printed = {f"byte-identical[{engine}/{mode}]: {parts_differ(['a'] * n, ['b'] * n)}" for engine, mode, n in (("mysql", "full", 1), ("mysql", "chunked", 3), ("mssql", "full", 1), ("mssql", "chunked", 3), ("mongo", "full", 1))}
    cols = [("id", "BIGINT"), ("v", "BIGINT"), ("updated_at", "TIMESTAMP"), ("_rivet_exported_at", "TIMESTAMP WITH TIME ZONE"), ("_rivet_row_hash", "BIGINT")]
    now = [(n, "TIMESTAMP_NS" if n == "updated_at" else t) for n, t in cols]
    why = stamped_differ(Stamped((1, 1), ((cols, []), (now, [])), (250000, 250000), None, None, None), 250000)
    printed |= {f"byte-identical[mssql/{mode}_as_init_writes_it]: {why}" for mode in ("full", "chunked")}
    assert held == printed, f"the ledger and the stage disagree: only in the ledger {sorted(held - printed)}, only in the stage {sorted(printed - held)}"
    assert match("byte-identical[postgres/full]: 1 of 1 parts differ in bytes", _dt.date(2026, 11, 24))[0] is None and match("byte-identical[mysql/full]: 2 of 2 parts differ in bytes", _dt.date(2026, 11, 24))[0] is None, \
        "an entry holds its own engine and cell only"


def _class_entries_hold_the_stage_messages() -> None:
    """Every `by_class` entry holds the message `failure_message` prints for any pair set of its own scenario, engine, tier and cause."""
    from .property_no_silent_null import Result, failure_message

    day = _dt.date(2026, 11, 24)
    for k in KNOWN_RED:
        if not k.by_class:
            continue
        m = _GATE_CLASS.match(k.match)
        assert m, f"a class entry is a gate message: {k.match}"
        for n in (1, 7, 9):
            rs = [Result(f"{m['kind']}/p{i}->none/full/parquet", "x") for i in range(n)]
            msg = failure_message(m["kind"], m["cause"], rs, m["matrix"], m["tier"] or "")
            assert match(msg, day)[0] is k, f"the class entry {k.match} does not hold the stage message {msg}"
    assert all(k.by_class for k in KNOWN_RED if "flap" in k.reason and _GATE_CLASS.match(k.match)), \
        "a gate entry whose reason says the pair set flaps between runs is keyed by class"
    for line in ("no_silent_null_load[oracle]: CHECK_RUN_SPLIT over 7 source->override pairs #c2f5d4cb",
                 "no_silent_null[oracle] smoke: CHECK_RUN_SPLIT over 8 source->override pairs #c64bbd9d"):
        assert match(line, day)[0] is not None, f"the printed gate line is held by the ledger: {line}"

def main() -> int:
    """Print the entry count when every entry is well formed, else the problems and exit 1."""
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    bad = problems()
    for b in bad:
        print(f"known_red: {b}", file=sys.stderr)
    if not bad:
        print(f"known_red: {len(KNOWN_RED)} entries, every reason dated")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())

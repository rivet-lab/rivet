"""Every journey of the operator walk by its name in docs/operator-journeys.yaml."""

from __future__ import annotations

from . import exports, loads, recovery
from .walk import SQL, Journey

JOURNEYS: dict[str, Journey] = {
    "J01": Journey(exports.quickstart),
    "J02": Journey(exports.readiness),
    "J03": Journey(exports.observe),
    "J04": Journey(exports.incremental, SQL),
    "J04-resume": Journey(exports.mongo_resume, ("mongo",)),
    "J05": Journey(exports.plan_apply),
    "J05-split": Journey(exports.plan_split, SQL),
    "J05-cursor": Journey(exports.plan_cursor, SQL),
    "J05-gone": Journey(exports.resume_over_damage),
    "J10": Journey(exports.read_back),
    "J14": Journey(exports.scheduler),
    "J15": Journey(exports.types),
    "J16": Journey(exports.binary_help, ("postgres",)),
    "J06": Journey(loads.batch_load),
    "J06-incremental": Journey(loads.incremental_load, SQL),
    "J06-outage": Journey(loads.load_outage),
    "J07": Journey(loads.cdc_cycle, cdc=True),
    "J07-files": Journey(loads.cdc_files, cdc=True),
    "J08": Journey(loads.cdc_command, cdc=True),
    "J08-throttle": Journey(loads.throttled),
    "J09": Journey(recovery.interrupted, SQL),
    "J09-keyset": Journey(recovery.interrupted_keyset, SQL),
    "J09-mongo": Journey(recovery.interrupted_collection, ("mongo",)),
    "J09-byte": Journey(recovery.one_byte),
    "J09-bucket-byte": Journey(recovery.one_byte_in_the_bucket),
    "J12": Journey(recovery.state_copy),
    "J13": Journey(recovery.state_refusals),
    "J13-upgrade": Journey(recovery.state_upgrade),
    "J13-unloaded": Journey(recovery.unloaded_runs),
    "J13-unloaded-cdc": Journey(recovery.unloaded_runs, cdc=True),
    "J13-locked": Journey(recovery.state_locked),
}

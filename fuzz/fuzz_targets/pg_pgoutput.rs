#![no_main]
//! Fuzz the PostgreSQL `pgoutput` decoder — messages and binary cells off the replication
//! slot. Must not panic.
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    rivet::fuzz::pg_pgoutput(data);
});

#![no_main]
//! Fuzz the Oracle LogMiner value decoder. Must not panic.
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    rivet::fuzz::oracle_mine_value(data);
});

#![no_main]
//! Fuzz the printer of a JSON document in a MySQL binlog row event. Must not panic.
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    rivet::fuzz::mysql_binlog_json(data);
});

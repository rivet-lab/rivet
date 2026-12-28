#![no_main]
//! Fuzz the decoder of a TIME cell in a MySQL binlog row event. Must not panic.
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    rivet::fuzz::mysql_binlog_time(data);
});

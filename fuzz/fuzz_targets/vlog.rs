//! See `badger::fuzz::vlog`.
#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| badger::fuzz::vlog(data));

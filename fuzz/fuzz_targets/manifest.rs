//! See `badger::fuzz::manifest`.
#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| badger::fuzz::manifest(data));

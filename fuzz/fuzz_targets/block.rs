//! See `badger::fuzz::block`.
#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| badger::fuzz::block(data));

#![no_main]

libfuzzer_sys::fuzz_target!(init: fdb_fuzz::seed("wal"), |input: &[u8]| {
    fdb_fuzz::run("wal", input);
});

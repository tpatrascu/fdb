#![no_main]

libfuzzer_sys::fuzz_target!(init: fdb_fuzz::seed("leaf"), |input: &[u8]| {
    fdb_fuzz::run("leaf", input);
});

#![no_main]

libfuzzer_sys::fuzz_target!(init: fdb_fuzz::seed("cdc"), |input: &[u8]| {
    fdb_fuzz::run("cdc", input);
});

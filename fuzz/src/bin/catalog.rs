#![no_main]

libfuzzer_sys::fuzz_target!(init: fdb_fuzz::seed("catalog"), |input: &[u8]| {
    fdb_fuzz::run("catalog", input);
});

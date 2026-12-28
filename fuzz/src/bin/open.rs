#![no_main]

libfuzzer_sys::fuzz_target!(init: fdb_fuzz::seed("open"), |input: &[u8]| {
    fdb_fuzz::run("open", input);
});

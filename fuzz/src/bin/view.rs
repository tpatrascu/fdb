#![no_main]

libfuzzer_sys::fuzz_target!(init: fdb_fuzz::seed("view"), |input: &[u8]| {
    fdb_fuzz::run("view", input);
});

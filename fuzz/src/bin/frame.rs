#![no_main]

libfuzzer_sys::fuzz_target!(init: fdb_fuzz::seed("frame"), |input: &[u8]| {
    fdb_fuzz::run("frame", input);
});

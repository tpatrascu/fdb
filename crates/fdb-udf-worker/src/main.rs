//! Confinement and ELF loading belong to this executable alone.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod worker;

fn main() -> std::process::ExitCode {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    worker::run();
    std::process::ExitCode::FAILURE
}

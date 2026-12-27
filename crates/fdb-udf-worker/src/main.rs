//! Only this executable will load code and establish confinement.
//! Refuse every launch until the sandbox and channel are implemented.
fn main() -> std::process::ExitCode {
    std::process::ExitCode::FAILURE
}

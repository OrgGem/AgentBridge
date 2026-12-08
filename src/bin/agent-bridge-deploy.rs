#[path = "../deploy/mod.rs"]
mod deploy;

fn main() -> std::process::ExitCode {
    match deploy::run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            std::process::ExitCode::from(if e.starts_with("REFUSED ") { 2 } else { 1 })
        }
    }
}

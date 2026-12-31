//! BrewDB workspace engineering automation (`cargo xtask`).

mod check_deps;

use std::env;
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("check-deps") => match check_deps::run_check_deps() {
            Ok(report) => {
                println!("{report}");
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("{err}");
                ExitCode::FAILURE
            }
        },
        Some("--help" | "-h" | "help") | None => {
            println!(
                "BrewDB xtask\n\nUsage:\n  cargo xtask check-deps    Validate 23-member 5-layer DAG, 8 dependency guardrails, and feature isolation"
            );
            ExitCode::SUCCESS
        }
        Some(other) => {
            eprintln!("error: unknown xtask subcommand `{other}`");
            eprintln!("run `cargo xtask --help` for usage");
            ExitCode::FAILURE
        }
    }
}

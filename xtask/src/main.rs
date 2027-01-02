//! BrewDB workspace engineering automation (`cargo xtask`).

mod check_deps;
mod vortex_bindings;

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
        Some("vortex-bindings") => {
            let check = match &args[1..] {
                [] => false,
                [flag] if flag == "--check" => true,
                _ => {
                    eprintln!("Usage: cargo xtask vortex-bindings [--check]");
                    return ExitCode::FAILURE;
                }
            };
            match vortex_bindings::run(check) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("Vortex binding generation failed: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Some("vortex-compat") => {
            if args.len() > 2 || args.get(1).is_some_and(|arg| arg != "--full") {
                eprintln!("Usage: cargo xtask vortex-compat [--full]");
                return ExitCode::FAILURE;
            }
            let status = std::process::Command::new("sh")
                .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/.."))
                .arg("crates/brew-vortex/tests/reference/verify.sh")
                .args(&args[1..])
                .status();
            match status {
                Ok(s) if s.success() => ExitCode::SUCCESS,
                Ok(s) => {
                    eprintln!("Vortex verification failed ({s})");
                    ExitCode::FAILURE
                }
                Err(err) => {
                    eprintln!("Cannot run the Vortex reference script: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Some("--help" | "-h" | "help") | None => {
            println!(
                "BrewDB xtask\n\nUsage:\n  cargo xtask check-deps    Validate 23-member 5-layer DAG, 8 dependency guardrails, and feature isolation\n  cargo xtask vortex-compat [--full]    Cross-read Vortex fixtures and generated cases\n  cargo xtask vortex-bindings [--check]    Generate or check the pinned Vortex FlatBuffers bindings"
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

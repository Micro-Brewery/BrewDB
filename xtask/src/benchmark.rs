//! Build brew and hand benchmark execution to an independent querybrew checkout.
//!
//! Querybrew owns data loading, engine adapters, SQL suites and result collection. This task
//! supplies the binary built from this tree and forwards querybrew's command-line arguments.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Run querybrew with the current brew binary and propagate a failed runner as a failed task.
pub(crate) fn run(root: &Path, args: &[String]) -> Result<(), String> {
    let harness = checkout(root, std::env::var_os("QUERYBREW_REPO"))?;
    let python = interpreter(&harness);
    if !python.is_file() {
        return Err(format!(
            "no querybrew virtual environment at {}\n  prepare querybrew with uv as described in its README",
            python.display()
        ));
    }
    let brew = build_brew(root)?;
    let caller =
        std::env::current_dir().map_err(|e| format!("could not read working directory: {e}"))?;
    println!("brew       {}", brew.display());
    println!("querybrew  {}", harness.display());
    let status = Command::new(&python)
        .arg(root.join("xtask/src/querybrew.py"))
        .arg(&brew)
        .arg(root.join("target/querybrew"))
        .arg(caller)
        .args(args)
        .current_dir(&harness)
        .status()
        .map_err(|e| format!("could not launch querybrew: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("querybrew failed ({status}), see its output above"))
    }
}

fn checkout(root: &Path, configured: Option<OsString>) -> Result<PathBuf, String> {
    let path = match configured {
        Some(set) if set.is_empty() => return Err("QUERYBREW_REPO must not be empty".into()),
        Some(set) => PathBuf::from(set),
        None => root.parent().ok_or("this repository has no parent directory")?.join("querybrew"),
    };
    if !path.join("benchmark.py").is_file() {
        return Err(format!(
            "no querybrew checkout at {}\n  place querybrew beside this repository or set QUERYBREW_REPO to its checkout",
            path.display()
        ));
    }
    path.canonicalize().map_err(|e| format!("could not resolve {}: {e}", path.display()))
}

fn interpreter(harness: &Path) -> PathBuf {
    if cfg!(windows) {
        harness.join(".venv/Scripts").join(binary("python"))
    } else {
        harness.join(".venv/bin/python")
    }
}

/// Build the brew binary the harness will drive.
///
/// Release rather than the `bench` profile that `cargo xtask bench` uses for the front end table.
/// The front end table measures this repository against itself and wants the profile that gives
/// the least noise. This one puts brew in a table next to binaries somebody else built and shipped,
/// and the honest thing to compare those against is the profile brew ships too.
pub(crate) fn build_brew(root: &Path) -> Result<PathBuf, String> {
    build(root, &["build", "--release", "--package", "brew-cli"], "brew")?;
    let path = root.join("target").join("release").join(binary("brew"));
    if path.is_file() {
        Ok(path)
    } else {
        Err(format!("built brew-cli and then could not find {}", path.display()))
    }
}

/// Run cargo in a directory, and say what it was building when it fails.
///
/// `RUSTFLAGS` is left alone here, unlike in the gate, which sets `-D warnings` so that a local run
/// is as strict as the workflow. This is not a gate. A warning in a dependency of the harness is
/// not a reason to refuse to produce a measurement, and somebody who cannot get a number because of
/// a lint is somebody who stops asking for numbers.
pub(crate) fn build(at: &Path, args: &[&str], what: &str) -> Result<(), String> {
    println!("cargo {} in {}", args.join(" "), at.display());
    let status = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
        .args(args)
        .current_dir(at)
        // `cargo xtask` is itself a cargo run, so these are set to this task's own package and
        // would be inherited by a build of something else entirely. Cargo does not read them, but
        // a build script in the tree below might, and a build script that reads the wrong package
        // name is a failure that takes an afternoon to find.
        .env_remove("CARGO_MANIFEST_DIR")
        .env_remove("CARGO_PKG_NAME")
        .env_remove("CARGO_PKG_VERSION")
        .status()
        .map_err(|e| format!("could not run cargo: {e}"))?;
    if status.success() { Ok(()) } else { Err(format!("{what} did not build")) }
}

/// An executable's file name on this platform.
pub(crate) fn binary(name: &str) -> String {
    format!("{name}{}", std::env::consts::EXE_SUFFIX)
}

#[cfg(test)]
mod tests {
    use super::checkout;
    use std::path::Path;

    #[test]
    fn a_missing_checkout_names_the_new_runner_and_override() {
        let error = checkout(Path::new("/no/such/tree/brew"), None).unwrap_err();
        assert!(error.contains("querybrew"), "{error}");
        assert!(error.contains("QUERYBREW_REPO"), "{error}");
    }

    #[test]
    fn an_invalid_override_does_not_fall_back_to_another_checkout() {
        let error = checkout(Path::new("/"), Some("/no/such/querybrew".into())).unwrap_err();
        assert!(error.contains("/no/such/querybrew"), "{error}");
    }

    #[test]
    fn an_empty_override_is_rejected() {
        assert!(checkout(Path::new("/"), Some("".into())).is_err());
    }

    #[test]
    fn the_root_of_the_filesystem_is_an_error_and_not_a_panic() {
        assert!(checkout(Path::new("/"), None).is_err());
    }

    #[test]
    fn an_executable_is_named_the_way_this_platform_names_one() {
        let name = super::binary("brew");
        assert!(name.starts_with("brew"));
        assert_eq!(name.ends_with(".exe"), cfg!(windows));
    }
}

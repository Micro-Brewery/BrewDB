//! Reproduce the Vortex 0.99.0 Rust bindings without a build-time compiler.
//! Keep in sync with vortex-data/vortex's xtask/src/generate_flatbuffers.rs.

use std::{env, fs, io, path::Path, process::Command};

const VERSION: &str = "26.12.11";
const SCHEMAS: [&str; 4] = [
    "vortex-array/array.fbs",
    "vortex-dtype/dtype.fbs",
    "vortex-layout/layout.fbs",
    "vortex-file/footer.fbs",
];
const HEADER: &str = "\
// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
//
// Regenerate with `cargo xtask vortex-bindings`.

";

pub(crate) fn run(check: bool) -> io::Result<()> {
    let flatc = env::var_os("FLATC").unwrap_or_else(|| "flatc".into());
    let version = Command::new(&flatc)
        .arg("--version")
        .output()
        .map_err(|e| {
            io::Error::other(format!(
                "cannot run {flatc:?} ({e}), set FLATC to flatc {VERSION}"
            ))
        })?;
    let actual = String::from_utf8_lossy(&version.stdout);
    if !version.status.success() || actual.trim() != format!("flatc version {VERSION}") {
        return Err(io::Error::other(format!(
            "expected flatc {VERSION}, got {actual:?}"
        )));
    }

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let crate_dir = root.join("crates/brew-vortex");
    let target = root.join("target");
    fs::create_dir_all(&target)?;
    let scratch = target.join(format!("vortex-bindings-{}", std::process::id()));
    fs::create_dir(&scratch)?;
    let result = generate(&flatc, &crate_dir, &scratch, check);
    let cleanup = fs::remove_dir_all(&scratch);
    result.and(cleanup)
}

fn generate(flatc: &std::ffi::OsStr, dir: &Path, scratch: &Path, check: bool) -> io::Result<()> {
    let schema_dir = dir.join("flatbuffers");
    let status = Command::new(flatc)
        .args([
            "--rust",
            "--filename-suffix",
            "",
            "--include-prefix",
            "fb",
            "-o",
        ])
        .arg(scratch)
        .arg("-I")
        .arg(&schema_dir)
        .args(SCHEMAS.map(|s| schema_dir.join(s)))
        .status()?;
    if !status.success() {
        return Err(io::Error::other(format!("flatc failed ({status})")));
    }
    let output = dir.join("src/fb");
    if !check {
        fs::create_dir_all(&output)?;
    }
    for schema in SCHEMAS {
        let name = Path::new(schema).file_name().unwrap();
        let source = fs::read_to_string(scratch.join(name).with_extension("rs"))?;
        let mut generated = String::from(HEADER);
        for line in source.lines() {
            generated.push_str(line.trim_end());
            generated.push('\n');
        }
        let file = output.join(name).with_extension("rs");
        if check {
            if fs::read(&file)? != generated.as_bytes() {
                return Err(io::Error::other(format!(
                    "{} differs from {schema}, run cargo xtask vortex-bindings",
                    file.display()
                )));
            }
        } else {
            fs::write(&file, generated)?;
        }
        println!(
            "{} {}",
            if check { "verified" } else { "wrote" },
            file.display()
        );
    }
    Ok(())
}

#!/bin/sh
# Build the pinned upstream oracle separately, outside BrewDB's Cargo graph.
# Requires a toolchain compatible with the upstream crate (tested with Rust 1.98).
set -eu
cd "$(dirname "$0")/../../../.."
fixtures="$PWD/crates/brew-vortex/tests/interop"
work="$PWD/target/vxinterop"
mkdir -p "$work/src"
cp "$fixtures/reference.rs" "$work/src/main.rs"
cat > "$work/Cargo.toml" <<'TOML'
[workspace]
[package]
name = "interop"
version = "0.1.0"
edition = "2024"
[dependencies]
vortex = { version = "=0.99.0", features = ["tokio"] }
tokio = { version = "1", features = ["full"] }
[profile.dev]
debug = 0
TOML
(cd "$work" && CARGO_TARGET_DIR="$work/target" cargo run)
cmp "$fixtures/official.vortex" "$work/official.vortex"
out=$(mktemp -d "$work/run.XXXXXXXX")
BREW_VORTEX_INTEROP_OUTPUT="$out/brew.vortex" cargo test --locked -p brew-vortex --test interop
"$work/target/debug/interop" "$out/brew.vortex"

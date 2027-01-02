#!/bin/sh
# Keep the pinned upstream oracle and its toolchain outside the production graph.
set -eu
cd "$(dirname "$0")/../../../.."
case "$*" in
    "") BREW_VORTEX_FULL=0 ;;
    --full) BREW_VORTEX_FULL=1 ;;
    *) echo "usage: verify.sh [--full]" >&2; exit 2 ;;
esac
reference="$PWD/crates/brew-vortex/tests/reference"
fixtures="$PWD/crates/brew-vortex/tests/fixtures/core2026.08.3"
work="$PWD/target/vxinterop"
mkdir -p "$work"
BREW_VORTEX_MATRIX=$(mktemp -d "$work/run.XXXXXXXX")
BREW_VORTEX_INTEROP_OUTPUT="$BREW_VORTEX_MATRIX/brew.vortex"
export BREW_VORTEX_MATRIX BREW_VORTEX_INTEROP_OUTPUT BREW_VORTEX_FULL
echo "Vortex compatibility artifacts in $BREW_VORTEX_MATRIX"
oracle() {
    CARGO_TARGET_DIR="$work/target" cargo run --locked --manifest-path "$reference/Cargo.toml" -- "$1"
}
oracle generate
for name in official packed edge; do
    cmp "$fixtures/$name.vortex" "$BREW_VORTEX_MATRIX/$name.vortex"
done
cargo test --locked -p brew-vortex --test interop --test compatibility --test fixtures
oracle check

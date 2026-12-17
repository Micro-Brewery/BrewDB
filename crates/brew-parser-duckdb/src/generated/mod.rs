//! Tables derived from the vendored grammar.
//!
//! Nothing in here is written by hand. `cargo xtask gen-grammar` produces it from
//! `crates/brew-parser-duckdb/grammar`, and `cargo xtask gen-grammar --check` runs in the gate and fails
//! if the checked in files and the grammar have drifted apart. Checked in rather than built in a
//! `build.rs` so that the diff of a grammar bump shows what actually changed, which is the whole
//! point of pinning it. `docs/specs/sql/20-the-grammar.md` section 5.

/// The keyword table, which is generated in the same run but lives in `brew-common` so that the
/// type printer can quote a field name that is a keyword.
pub use brew_common::generated::keywords;
pub mod rules;

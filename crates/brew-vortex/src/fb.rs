//! Generated from the Apache-2.0 schemas in `crates/brew-vortex/flatbuffers/`.
//! Schemas (trailing spaces trimmed) come from [Vortex 0.99.0](https://github.com/vortex-data/vortex/tree/0.99.0):
//! `vortex-array/flatbuffers/` supplies array and dtype, `vortex-layout/flatbuffers/`
//! supplies layout, and `vortex-file/flatbuffers/` supplies footer.
//! Run `cargo xtask vortex-bindings` with flatc 26.12.11 (`FLATC` or PATH).
//! Use `--check` to compare without rewriting. The generator targets `crate::fb`
//! for imports and trims trailing whitespace.
#![allow(
    clippy::all,
    dead_code,
    unsafe_op_in_unsafe_fn,
    unused_imports,
    unused_qualifications,
    missing_debug_implementations,
    unreachable_pub,
    non_snake_case,
    non_camel_case_types,
    mismatched_lifetime_syntaxes
)]

pub(crate) mod array {
    include!("fb/array.rs");
}
pub(crate) mod dtype {
    include!("fb/dtype.rs");
}
pub(crate) mod layout {
    include!("fb/layout.rs");
}
pub(crate) mod footer {
    include!("fb/footer.rs");
}

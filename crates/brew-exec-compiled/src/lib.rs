//! Compiled query execution backend.
//!
//! Rank 13 in the layer rule, equal sibling to `brew-exec-vectorized` with zero dependency on
//! vectorized operator implementations. Organized into explicit compilation layers:
//! - [`ir`]: flat SSA pipeline IR (QIR), parser, printer, and verifier.
//! - [`interp`]: QIR interpreter tier.
//! - [`direct`]: single-pass x86-64 machine-code emitter.
//! - [`clif`]: optional Cranelift optimizing JIT tier (`qc-clif` feature).
//! - [`rt`]: compiled runtime ABI, strings, hash tables, and executable code arena.
//! - [`plan`]: compiled physical plan and refusal reporting.
//! - [`pipe`]: pipeline splitting at breakers.
//! - [`codegen`]: QIR pipeline function generation.
//! - [`driver`]: tiered pipeline driver, runtime host seam, and result assembly.
//! - [`lowerer`]: `PhysicalPlan` to `MetaPipeline` lowering facade.

#![deny(unsafe_code)]

#[cfg(feature = "qc-clif")]
pub mod clif;
pub mod codegen;
pub mod direct;
pub mod driver;
pub mod interp;
pub mod ir;
pub mod lowerer;
pub mod pipe;
pub mod plan;
pub mod rt;

pub use driver::{
    Ablate, Answer, Compiled, CompiledHost, Options, Refusal, Report, ScanHandoff, Switch,
    Switches, Tier, TopCutoff, Under, compile, compile_over, compile_physical, compile_with,
    moved_up,
};
pub use lowerer::{CompileRefusal, CompileTier, CompiledLowerer};

//! The runtime compiled pipelines call, per `docs/specs/compiler/05-pipelines-and-state.md` and section 6.5 of
//! `docs/specs/compiler/06-qir.md`: the morsel and state ABI, `str16` strings and the heap they live in,
//! `LIKE` patterns, the aggregation and join hash tables, and [`Rt`], which implements every
//! function in the catalogue for whichever tier runs the code. It also owns the executable memory
//! the native tiers load their code into, in [`code`].

#![deny(unsafe_code)]

pub mod abi;
mod ablate;
pub mod code;
pub mod join;
pub mod like;
mod mem;
pub mod native;
#[path = "rt.rs"]
mod runtime;
pub mod table;
pub mod text;

pub use ablate::Ablate;
pub use runtime::{Kernel, Maker, RUNTIME_ERROR, Rt, hash};

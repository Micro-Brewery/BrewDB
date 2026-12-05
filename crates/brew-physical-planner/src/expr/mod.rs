//! Shared physical expression compilation, binding, ordering, and vectorized evaluation.

pub(crate) mod eval;
pub(crate) mod expressions;
pub(crate) mod fused;
pub(crate) mod lambda;
pub(crate) mod ordering;
pub(crate) mod prepared;
pub(crate) mod written;

pub use eval::{evaluate, evaluate_all, evaluate_all_in_time_zone};
pub use expressions::{InputBindings, InputExpressions};
pub use prepared::{Prepared, Scratch};
pub use written::written;

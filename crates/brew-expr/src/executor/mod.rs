//! Bind inputs, prepare expression programs and evaluate batches without a relational plan.

pub(crate) mod eval;
pub(crate) mod expressions;
pub(crate) mod fused;
pub(crate) mod lambda;
pub(crate) mod ordering;
pub(crate) mod program;
pub(crate) mod written;

pub use eval::{evaluate, evaluate_all, evaluate_all_in_time_zone};
pub use expressions::{InputBindings, InputExpressions};
pub use program::{ExpressionExecutor, ExpressionState, Projection};
pub use written::written;
mod calls;
pub use calls::{ExecutionInput, FunctionProvider, Intrinsic, LambdaKind};

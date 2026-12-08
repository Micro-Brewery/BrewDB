//! Built-in concrete bound expression nodes (aligned with DuckDB's `Bound*Expression`).
//!
//! Each expression kind lives in its own module and directly implements
//! [`Expression`](super::Expression), mirroring `brew-logical-planner/src/operators/`
//! with no closed central `Expr` or `ExpressionClass` enum.

mod aggregate;
mod case;
mod cast;
mod column;
mod compare;
mod conjunction;
mod constant;
mod function;
mod input;
mod lambda;
mod window;

pub use aggregate::AggregateExpr;
pub use case::CaseExpr;
pub use cast::CastExpr;
pub use column::ColumnExpr;
pub use compare::CompareExpr;
pub use conjunction::ConjunctionExpr;
pub use constant::ConstantExpr;
pub use function::FunctionExpr;
pub use input::InputExpr;
pub use lambda::{LambdaExpr, LambdaParamExpr};
pub use window::WindowExpr;

//! Shared physical nodes, input layouts and binding views, independent of execution backends.

#![forbid(unsafe_code)]

mod expressions;
mod operator;
mod operators;
mod plan;
mod properties;
mod registry;
mod schema;
mod source;
mod validation;

pub use expressions::{InputBindings, InputExpressions};
pub use operator::{Operator, PhysicalNode, PhysicalOperator};
pub use operators::{Filter, Project, Scan};
pub use plan::PhysicalPlan;
pub use properties::{Boundedness, Properties};
pub use registry::OperatorRegistry;
pub use schema::Schema;
pub use source::{FilterMode, ScanPredicate, SourceBinding, SourceId, TableReference};
pub use validation::{ExpressionBinder, OperatorContext};

#[cfg(test)]
mod tests;

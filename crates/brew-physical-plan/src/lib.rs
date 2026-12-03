//! Shared physical nodes, input layouts and binding views, independent of execution backends.

#![forbid(unsafe_code)]

mod expressions;
mod filter;
mod operator;
mod plan;
mod project;
mod properties;
mod registry;
mod scan;
mod schema;
mod source;
mod validation;

pub use expressions::{InputBindings, InputExpressions};
pub use filter::Filter;
pub use operator::{Operator, PhysicalOperator};
pub use plan::PhysicalPlan;
pub use project::Project;
pub use properties::{Boundedness, Properties};
pub use registry::OperatorRegistry;
pub use scan::Scan;
pub use schema::Schema;
pub use source::{FilterMode, ScanPredicate, SourceBinding, SourceId, TableReference};
pub use validation::{ExpressionBinder, OperatorContext};

#[cfg(test)]
mod tests;

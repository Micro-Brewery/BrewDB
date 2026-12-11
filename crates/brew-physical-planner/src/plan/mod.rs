//! Physical plan IR, operator contracts, properties, schemas, and validation.

pub(crate) mod execution;
pub(crate) mod operator;
pub(crate) mod operator_context;
#[path = "plan.rs"]
pub(crate) mod tree;
pub(crate) mod properties;
pub(crate) mod schema;
pub(crate) mod source;
pub(crate) mod validation;

pub use execution::{ExecutionCapabilities, OperatorStates, PrepareContext, ScanCursor};
pub use operator::{Operator, PhysicalOperator, PhysicalOperatorVisitor, PhysicalRole};
pub use operator_context::{ExpressionBinder, OperatorContext};
pub use tree::PhysicalPlan;
pub use properties::{Boundedness, Properties};
pub use schema::Schema;
pub use source::{FilterMode, ScanPredicate, TableReference};

//! Physical plan IR, operator contracts, properties, schemas, and validation.

pub(crate) mod execution;
pub(crate) mod operator;
pub(crate) mod operator_context;
pub(crate) mod properties;
pub(crate) mod schema;
pub(crate) mod source;
#[path = "plan.rs"]
pub(crate) mod tree;
pub(crate) mod validation;

pub use execution::{
    ExecutionCapabilities, ExecutionResources, InputOrder, OperatorStates, PrepareContext,
    ScanCursor,
};
pub use operator::{Operator, PhysicalOperator, PhysicalOperatorVisitor, PhysicalRole};
pub use operator_context::{ExpressionBinder, OperatorContext};
pub use properties::{Boundedness, Properties};
pub use schema::Schema;
pub use source::{FilterMode, ScanPredicate, TableReference};
pub use tree::PhysicalPlan;

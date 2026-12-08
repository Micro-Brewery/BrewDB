//! Physical plan IR, operator contracts, properties, schemas, and validation.

pub(crate) mod execution;
pub(crate) mod operator;
pub(crate) mod operator_context;
pub(crate) mod plan;
pub(crate) mod properties;
pub(crate) mod schema;
pub(crate) mod source;
pub(crate) mod validation;

pub use execution::{ExecutionCapabilities, OperatorStates, PrepareContext, ScanCursor};
pub use operator::{Operator, PhysicalOperator, PhysicalOperatorVisitor, PhysicalRole};
pub use operator_context::{ExpressionBinder, OperatorContext};
pub use plan::PhysicalPlan;
pub use properties::{Boundedness, Properties};
pub use schema::Schema;
pub use source::{FilterMode, ScanPredicate, SourceBinding, SourceId, TableReference};

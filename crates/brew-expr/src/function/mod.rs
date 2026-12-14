//! Execution contracts, descriptors and bound expression functions.

mod aggregate;
mod arguments;
pub use arguments::{
    Nullability, ReturnField, ScalarFunctionArgs, ScalarPrepareArgs, expression_nullability,
};
mod bound;
mod descriptor;
pub mod evaluation;
mod identity;
mod lambda;
mod list_aggregate;
mod scalar;
mod window;

pub use aggregate::{AggregateFunction, AggregateState};
pub use bound::{BoundFunction, FunctionImplementation, Registration};
pub use descriptor::{
    ErrorBehavior, FunctionDescriptor, FunctionKind, FunctionProperties, NullBehavior, Signature,
    Volatility,
};
pub use identity::FunctionId;
pub use lambda::{LambdaBody, LambdaFunction};
pub use scalar::{ScalarFunction, Written};
pub use window::{
    WindowContext, WindowFrame, WindowFunction, WindowFunctionArgs, WindowPartitionArgs,
    WindowPosition,
};

pub use list_aggregate::ListAggregate;

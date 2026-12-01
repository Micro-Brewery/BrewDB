//! Function contracts, descriptors and versioned registration.

mod aggregate;
mod descriptor;
mod lambda;
mod registry;
mod scalar;
mod window;

pub use aggregate::{AggregateFunction, AggregateState};
pub use descriptor::{
    ErrorBehavior, FunctionDescriptor, FunctionKind, NullBehavior, Signature, Volatility,
};
pub use lambda::{LambdaBody, LambdaFunction};
pub use registry::{
    BoundFunction, FunctionId, FunctionImplementation, FunctionRegistry, FunctionView,
    Registration, Registry, RegistryView,
};
pub use scalar::{
    ScalarBindContext, ScalarFunction, ScalarFunctionBinding, ScalarFunctionFactory, Written,
};
pub use window::WindowFunction;

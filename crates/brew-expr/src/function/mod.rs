//! Function contracts, descriptors and versioned registration.

mod aggregate;
mod descriptor;
mod lambda;
mod list_aggregate;
mod registry;
mod scalar;
mod window;

pub use aggregate::{
    AggregateFunction, AggregateFunctionBinding, AggregateFunctionFactory, AggregateState,
};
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
pub use window::{
    WindowContext, WindowFrame, WindowFunction, WindowFunctionBinding, WindowFunctionFactory,
    WindowPosition,
};

pub use list_aggregate::ListAggregate;

//! Function semantics and instance-independent, versioned registration facilities.
#![forbid(unsafe_code)]

mod aggregate;
mod descriptor;
mod registry;
mod scalar;
mod window;

pub use aggregate::{AggregateFunction, AggregateState};
pub use descriptor::{
    ErrorBehavior, FunctionDescriptor, FunctionKind, NullBehavior, Signature, Volatility,
};
pub use registry::{
    BoundFunction, FunctionId, FunctionImplementation, FunctionRegistry, FunctionView,
    Registration, Registry, RegistryView,
};
pub use scalar::ScalarFunction;
pub use window::WindowFunction;

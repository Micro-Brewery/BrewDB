//! SQL table function registration, binding and execution contracts.

mod registry;

pub use brew_storage::table_function::{
    ReplacementScan, TableFunction, TableFunctionArgs, TableFunctionBindContext,
    TableFunctionBindData, TableFunctionSignature, TableFunctionStorage, TableFunctionTypes,
};
pub use registry::{TableDispatch, TableFunctionRegistry, TableFunctionView, TableRegistration};

//! Assembly of the scalar implementations supplied by this crate.

use crate::abs::Abs;
use brew_common::{LogicalType, Result};
use brew_expr::{FunctionDescriptor, FunctionRegistry, NullBehavior};
use std::sync::Arc;

/// Register the minimal migrated family. Existing overloads stay in the legacy table until R06.
pub fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    for ty in [LogicalType::Integer, LogicalType::BigInt] {
        let mut descriptor = FunctionDescriptor::scalar("abs", vec![ty.clone()], ty);
        descriptor.null_behavior = NullBehavior::Strict;
        registry.register_scalar(descriptor, Arc::new(Abs))?;
    }
    Ok(())
}

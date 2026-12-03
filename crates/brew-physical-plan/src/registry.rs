//! Type-identified backend preparation handlers; no closed list of physical node kinds.

use crate::PhysicalOperator;
use brew_common::{Error, Result};
use std::any::TypeId;
use std::collections::HashMap;

/// A backend's handlers, keyed by concrete physical-node identity rather than diagnostic names.
#[derive(Debug)]
pub struct OperatorRegistry<H> {
    handlers: HashMap<TypeId, H>,
}
impl<H> Default for OperatorRegistry<H> {
    fn default() -> Self {
        Self { handlers: HashMap::new() }
    }
}
impl<H> OperatorRegistry<H> {
    /// Register a node's backend preparation handler.
    ///
    /// # Errors
    /// If the node type already has a handler; registrations never silently replace semantics.
    pub fn register<T: PhysicalOperator>(&mut self, handler: H) -> Result<()> {
        match self.handlers.entry(TypeId::of::<T>()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(handler);
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                Err(Error::invalid_input("physical operator handler is already registered"))
            }
        }
    }
    /// Look up a node before preparing resources or producing output.
    ///
    /// # Errors
    /// If this backend has no handler for the concrete node type.
    pub fn handler(&self, node: &dyn PhysicalOperator) -> Result<&H> {
        self.handlers.get(&node.type_id()).ok_or_else(|| {
            Error::not_implemented(format!(
                "no backend preparation handler for physical operator {}",
                node.name()
            ))
        })
    }
}

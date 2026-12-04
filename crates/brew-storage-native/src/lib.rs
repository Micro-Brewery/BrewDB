//! Native columnar storage engine plugin implementing [`brew_storage::api::StorageEngine`].
//!
//! During `codex/arch-v2`, this crate stands up the isolated native storage boundary so
//! `brew-catalog`, `brew-plan`, `brew-exec`, and `brew-qc` never import concrete native format
//! internals. Existing format modules in `brew-native` migrate into this crate in Phase 2.

#![forbid(unsafe_code)]

use std::sync::Arc;

use brew_common::{Error, Field, Result};
use brew_io::vfs::Location;
use brew_storage::api::{
    AttachedStorage, StorageEngine, StorageOptions, TableStorage, TxnContext,
};

/// Native columnar file storage engine factory.
#[derive(Debug, Default, Clone, Copy)]
pub struct NativeStorageEngine;

impl NativeStorageEngine {
    /// Creates a new native storage engine instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

/// An opened native database file container.
#[derive(Debug)]
pub struct NativeAttachedStorage {
    location: Location,
    read_only: bool,
}

impl AttachedStorage for NativeAttachedStorage {
    fn engine_name(&self) -> &'static str {
        "native"
    }

    fn location(&self) -> &Location {
        &self.location
    }

    fn is_read_only(&self) -> bool {
        self.read_only
    }

    fn create_table(
        &self,
        _txn: &TxnContext,
        schema_name: &str,
        table_name: &str,
        _columns: &[Field],
    ) -> Result<Arc<dyn TableStorage>> {
        Err(Error::not_implemented(format!(
            "native storage table creation for `{schema_name}.{table_name}` migrates in Phase 2"
        )))
    }

    fn drop_table(&self, _txn: &TxnContext, schema_name: &str, table_name: &str) -> Result<()> {
        Err(Error::not_implemented(format!(
            "native storage table drop for `{schema_name}.{table_name}` migrates in Phase 2"
        )))
    }

    fn checkpoint(&self) -> Result<()> {
        Err(Error::not_implemented("native storage checkpoint migrates in Phase 2"))
    }
}

impl StorageEngine for NativeStorageEngine {
    fn name(&self) -> &'static str {
        "native"
    }

    fn open(&self, options: &StorageOptions) -> Result<Arc<dyn AttachedStorage>> {
        Ok(Arc::new(NativeAttachedStorage {
            location: options.location.clone(),
            read_only: options.read_only,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opens_native_storage_handle_behind_trait() {
        let engine: Arc<dyn StorageEngine> = Arc::new(NativeStorageEngine::new());
        let attached = engine
            .open(&StorageOptions {
                location: Location::new("/tmp/test.brew"),
                read_only: true,
                memory_limit: None,
            })
            .expect("open native storage");
        assert_eq!(attached.engine_name(), "native");
        assert!(attached.is_read_only());
    }
}

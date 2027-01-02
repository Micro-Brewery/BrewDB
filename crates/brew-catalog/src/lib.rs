//! SQL directory objects and database-local catalog access.
//!
//! The engine enlists one database transaction before accessing its catalog.
//! Managed Cellar tables share their UUID with the SQL object. Only the
//! managed adapter needs to know both identifier types.
//!
//! A managed database exposes three interfaces on the same allocation.
//! SQL operations stage work on the enlisted transaction. Calling a separate
//! publishing Cellar operation from SQL DDL would split the commit.
//!
//! ```
//! use brew_catalog::Catalog;
//! use brew_cellar::CellarCatalog;
//! use brew_txn::TransactionManager;
//! use std::sync::Arc;
//!
//! fn attach<T: Catalog + CellarCatalog + 'static>(managed: Arc<T>) {
//!     let sql: Arc<dyn Catalog> = managed.clone();
//!     let storage: Arc<dyn CellarCatalog> = managed;
//!     let manager: Arc<dyn TransactionManager> = sql.clone();
//! }
//! ```

mod catalog;
mod entry;

pub use catalog::Catalog;
pub use entry::{
    CatalogEntry, CatalogNamespace, CatalogType, DatabaseEntry, ObjectId, RelationEntry,
    SchemaEntry, TableEntry, ViewEntry,
};

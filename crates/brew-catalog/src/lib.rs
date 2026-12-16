//! Schemas, tables, views, constraints, sequences, macros, triggers, and name resolution.
//!
//! Rank 1 in the layer rule: pure SQL metadata depending only on `brew-common`, with zero
//! dependency on storage or vector crates. See `xtask/layers.toml` and
//! `docs/specs/18-package-layout.md`.

#![forbid(unsafe_code)]

pub mod alter;
pub mod catalog;
pub mod constraints;
pub mod index;
pub mod keys;
pub mod macros;
pub mod manager;
pub mod mirror;
pub mod name;
pub mod search;
pub mod system;
pub mod table;
pub mod trigger;
pub mod view;

pub use alter::Alteration;
pub use catalog::{
    Catalog, DEFAULT_CATALOG, DEFAULT_SCHEMA, DETACHED, Database, Entry, Schema, Sequence, UserType,
};
pub use catalog::{NameResolver, NameStamp};
pub use constraints::{ForeignKeySpec, IndexSpec, TableConstraints};
pub use index::Index;
pub use keys::{Constraint, ForeignKey, Identity, Key};
pub use macros::{Macro, Overload, Parameter};
pub use manager::{
    CatalogEntry, CatalogHandle, CatalogManager, CatalogSnapshot, CatalogStore, EntryKind,
    IndexCatalogEntry, MacroCatalogEntry, SchemaEntry, SequenceCatalogEntry, TableCatalogEntry,
    ViewCatalogEntry,
};
pub use mirror::{FileStamp, MIRROR_CATALOG};
pub use name::{QualifiedName, same_name};
pub use search::{SearchEntry, SearchPath};
pub use system::{INFORMATION_SCHEMA, PG_CATALOG, SYSTEM_CATALOG, TEMP_CATALOG};
pub use table::{TableMeta, duplicate_check, next_revision, null_in, pg_text, revision_now};
pub use trigger::{Event, Trigger};
pub use view::View;

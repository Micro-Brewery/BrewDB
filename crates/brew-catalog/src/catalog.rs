//! Transactional SQL directory for one database.
use crate::{ObjectId, RelationEntry, SchemaEntry};
use brew_txn::{Transaction, TransactionManager, TxnFuture};
use std::sync::Arc;

/// Resolve one name component within an explicit scope. The caller owns the
/// search path and obtains each handle from this database's transaction manager
/// via [brew_txn::TransactionContext], declaring write access before DDL.
///
/// Lookups and listings see the transaction's own staged edits. A mutation
/// stages changes only. The database transaction must atomically validate
/// and publish the final bindings, dependencies and underlying storage edits.
/// A foreign handle must fail. Entry handles remain immutable across changes.
///
/// A create requires a vacant name and a fresh ID at version one. Replacing
/// (including renaming) or dropping requires the expected name, ID and version
/// to still match. A replacement preserves identity, kind and parent, advances
/// one version and cannot displace another binding. A dropped ID stays retired.
/// Lists use ascending ASCII-folded names, preserving the original spelling.
pub trait Catalog: TransactionManager {
    fn get_schema<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        name: &'a str,
    ) -> TxnFuture<'a, Option<Arc<SchemaEntry>>>;

    fn list_schemas<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
    ) -> TxnFuture<'a, Vec<Arc<SchemaEntry>>>;

    fn create_schema<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        schema: Arc<SchemaEntry>,
    ) -> TxnFuture<'a, ()>;

    /// Renaming a schema requires an empty namespace.
    /// Rename an empty schema, preserving its identity.
    fn replace_schema<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        expected: &'a SchemaEntry,
        next: Arc<SchemaEntry>,
    ) -> TxnFuture<'a, ()>;

    /// Reject a nonempty schema.
    fn drop_schema<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        expected: &'a SchemaEntry,
    ) -> TxnFuture<'a, ()>;

    /// Tables and views compete for one binding per schema and folded name.
    fn get_relation<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        schema: ObjectId,
        name: &'a str,
    ) -> TxnFuture<'a, Option<RelationEntry>>;

    fn list_relations<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        schema: ObjectId,
    ) -> TxnFuture<'a, Vec<RelationEntry>>;

    /// Require an existing parent and valid database-local dependencies.
    fn create_relation<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        relation: RelationEntry,
    ) -> TxnFuture<'a, ()>;

    /// Validate dependency edges against the proposed transaction view.
    fn replace_relation<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        expected: &'a RelationEntry,
        next: RelationEntry,
    ) -> TxnFuture<'a, ()>;

    /// Reject removal while another visible object depends on this ID.
    fn drop_relation<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        expected: &'a RelationEntry,
    ) -> TxnFuture<'a, ()>;
}

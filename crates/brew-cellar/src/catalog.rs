//! Storage-independent directory and publication contract for Cellar tables.
use crate::{
    Commit, CommitNumber, CommitStatus, FileSeqRange, Snapshot, TableId, TableMetadata, TxnId,
};
use brew_common::{BrewError, BrewResult, ErrorKind};
use std::pin::Pin;

/// A nonempty path of literal name components. The root is represented by
/// `None` in listings. Backends must encode components separately, including
/// any embedded dots or slashes. SQL name folding belongs to the caller.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct NamespaceIdent(Vec<String>);

fn validate_component(name: &str) -> BrewResult<()> {
    if name.trim().is_empty() || name.contains('\0') {
        return Err(BrewError::invalid_input("invalid catalog name component"));
    }
    Ok(())
}

impl NamespaceIdent {
    pub fn new(levels: Vec<String>) -> BrewResult<Self> {
        if levels.is_empty() {
            return Err(BrewError::invalid_input("missing namespace"));
        }
        for level in &levels {
            validate_component(level)?;
        }
        Ok(Self(levels))
    }

    pub fn levels(&self) -> &[String] {
        &self.0
    }

    pub fn parent(&self) -> Option<Self> {
        (self.0.len() > 1).then(|| Self(self.0[..self.0.len() - 1].to_vec()))
    }
}

/// A name binding. A rename changes the binding but preserves the table ID.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct TableIdent {
    namespace: NamespaceIdent,
    name: String,
}

impl TableIdent {
    pub fn new(namespace: NamespaceIdent, name: String) -> BrewResult<Self> {
        validate_component(&name)?;
        Ok(Self { namespace, name })
    }

    pub fn namespace(&self) -> &NamespaceIdent {
        &self.namespace
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

/// Executor-independent future returned by a dynamically dispatched catalog.
pub type CatalogFuture<'a, T> = Pin<Box<dyn Future<Output = BrewResult<T>> + Send + 'a>>;

/// Directory, version and commit authority for one catalog.
///
/// Require existing parents and vacant destinations. Renaming or dropping a
/// namespace is allowed only when it has no tables or child namespaces.
/// Listings return immediate children in identifier order. Dropped table IDs
/// must never be rebound, even if the same name is created again.
///
/// Every mutation carrying a transaction ID binds that non-nil ID to its entire
/// intent. Match the original decision before testing preconditions again.
/// Reject reuse for a different intent. Once submitted, publication must
/// survive cancellation of the caller. A conflict guarantees no publication.
/// On uncertain outcomes, including failed snapshot acquisition after a
/// possible commit, report CommitOutcomeUnknown with the original transaction ID.
/// Resolve that ID before retrying or reclaiming staged files.
pub trait CellarCatalog: Send + Sync {
    fn create_namespace(&self, ident: NamespaceIdent, txn_id: TxnId) -> CatalogFuture<'_, ()>;
    fn get_namespace(&self, ident: NamespaceIdent) -> CatalogFuture<'_, NamespaceIdent>;
    fn list_namespaces(
        &self,
        parent: Option<NamespaceIdent>,
    ) -> CatalogFuture<'_, Vec<NamespaceIdent>>;
    fn rename_namespace(
        &self,
        from: NamespaceIdent,
        to: NamespaceIdent,
        txn_id: TxnId,
    ) -> CatalogFuture<'_, ()>;
    fn drop_namespace(&self, ident: NamespaceIdent, txn_id: TxnId) -> CatalogFuture<'_, ()>;

    /// Atomically bind the fresh metadata ID and create its initial version zero.
    fn create_table(
        &self,
        ident: TableIdent,
        metadata: TableMetadata,
        txn_id: TxnId,
    ) -> CatalogFuture<'_, TableId>;
    fn load_table(&self, ident: TableIdent) -> CatalogFuture<'_, TableId>;
    fn list_tables(&self, namespace: NamespaceIdent) -> CatalogFuture<'_, Vec<TableIdent>>;

    /// Check the source ID and destination vacancy in the same publication.
    fn rename_table(
        &self,
        from: TableIdent,
        to: TableIdent,
        expected: TableId,
        txn_id: TxnId,
    ) -> CatalogFuture<'_, ()>;
    /// A different binding at this name must fail the expected-ID check.
    fn drop_table(
        &self,
        ident: TableIdent,
        expected: TableId,
        txn_id: TxnId,
    ) -> CatalogFuture<'_, ()>;

    /// Pin the latest confirmed version for None, or exactly the requested
    /// retained version. Never substitute the latest for an unavailable version.
    fn load_snapshot(
        &self,
        table: TableId,
        version: Option<CommitNumber>,
    ) -> CatalogFuture<'_, Snapshot>;

    /// Publish a nonempty batch of distinct tables with a single shared transaction
    /// ID. Each target number must immediately follow the current version.
    /// Validate all transitions with TableState::apply_for_write and publish
    /// all or none under one decision. Return snapshots in input order, each
    /// pinned at the exact published commit. No cross-table read isolation
    /// follows from atomic publication.
    fn commit_many(&self, commits: Vec<Commit>) -> CatalogFuture<'_, Vec<Snapshot>>;

    /// A single table uses the same conditional publication protocol.
    fn commit(&self, commit: Commit) -> CatalogFuture<'_, Snapshot> {
        Box::pin(async move {
            let (id, number, txn_id) = (commit.table_id, commit.number, commit.txn_id);
            let snapshots = self.commit_many(vec![commit]).await?;
            let [snapshot]: [Snapshot; 1] = snapshots.try_into().map_err(|_| unknown(txn_id))?;
            committed_snapshot(snapshot, id, number, txn_id)
        })
    }

    /// Resolve the original transaction across the catalog, including multi-table writes.
    /// A successful lookup without a final decision returns [`CommitStatus::Unknown`].
    /// A failed lookup returns an error. Only [`CommitStatus::Aborted`] permits
    /// retrying the same change under a new transaction ID.
    fn resolve(&self, txn_id: TxnId) -> CatalogFuture<'_, CommitStatus>;

    /// Durably fence and advance the table-local bound independently of
    /// snapshots. Never issue an unconfirmed range or recycle abandoned IDs.
    fn reserve_file_seq(&self, table: TableId, count: u64) -> CatalogFuture<'_, FileSeqRange>;
}

pub(crate) fn unknown(txn_id: TxnId) -> BrewError {
    BrewError::new(
        ErrorKind::CommitOutcomeUnknown,
        "invalid publication response, resolve the original transaction",
    )
    .with_txn_id(txn_id.as_u128())
}

pub(crate) fn committed_snapshot(
    snapshot: Snapshot,
    id: TableId,
    number: CommitNumber,
    txn_id: TxnId,
) -> BrewResult<Snapshot> {
    if snapshot.table_id() != id || snapshot.commit() != number {
        return Err(unknown(txn_id));
    }
    snapshot
        .check_expired()
        .map_err(|err| unknown(txn_id).with_source(err))?;
    Ok(snapshot)
}

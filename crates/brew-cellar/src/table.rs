//! Stable handle to a Cellar table.
use crate::catalog::{committed_snapshot, unknown};
use crate::{
    CellarCatalog, Commit, CommitNumber, FileSeqRange, Snapshot, TableId, TableIdent, TableMetadata,
};
use brew_common::{AttemptId, BrewError, BrewResult};
use brew_txn::Decision;
use std::{fmt, sync::Arc};

/// An opened table. The name is retained for diagnostics. All operations
/// address the original ID, even after a rename or a drop followed by create.
#[derive(Clone)]
pub struct Table {
    id: TableId,
    ident: TableIdent,
    catalog: Arc<dyn CellarCatalog>,
}

impl fmt::Debug for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Table")
            .field("id", &self.id)
            .field("ident", &self.ident)
            .finish_non_exhaustive()
    }
}

impl Table {
    pub async fn load(catalog: Arc<dyn CellarCatalog>, ident: TableIdent) -> BrewResult<Self> {
        let id = catalog.load_table(ident.clone()).await?;
        if id.is_nil() {
            return Err(BrewError::corruption("catalog returned a nil table ID"));
        }
        Ok(Self { id, ident, catalog })
    }

    pub async fn create(
        catalog: Arc<dyn CellarCatalog>,
        ident: TableIdent,
        metadata: TableMetadata,
        attempt: AttemptId,
    ) -> BrewResult<Self> {
        if attempt.is_nil() {
            return Err(BrewError::invalid_input("nil create attempt"));
        }
        metadata.validate_write()?;
        let id = metadata.table_id();
        if catalog
            .create_table(ident.clone(), metadata, attempt)
            .await?
            != id
        {
            return Err(unknown(attempt));
        }
        Ok(Self { id, ident, catalog })
    }

    pub fn id(&self) -> TableId {
        self.id
    }

    /// Name at open time. Resolve the current name separately after a rename.
    pub fn ident(&self) -> &TableIdent {
        &self.ident
    }

    pub async fn snapshot(&self) -> BrewResult<Snapshot> {
        self.load_snapshot(None).await
    }

    pub async fn snapshot_at(&self, version: CommitNumber) -> BrewResult<Snapshot> {
        self.load_snapshot(Some(version)).await
    }

    async fn load_snapshot(&self, version: Option<CommitNumber>) -> BrewResult<Snapshot> {
        let snapshot = self.catalog.load_snapshot(self.id, version).await?;
        if snapshot.table_id() != self.id || version.is_some_and(|v| snapshot.commit() != v) {
            return Err(BrewError::corruption(
                "catalog returned a different table or version",
            ));
        }
        snapshot.check_expired()?;
        Ok(snapshot)
    }

    pub async fn commit(&self, commit: Commit) -> BrewResult<Snapshot> {
        if commit.table_id != self.id || commit.attempt_id.is_nil() {
            return Err(BrewError::invalid_input("invalid table commit identity"));
        }
        let (number, attempt) = (commit.number, commit.attempt_id);
        let snapshot = self.catalog.commit(commit).await?;
        committed_snapshot(snapshot, self.id, number, attempt)
    }

    /// The attempt is scoped to the catalog, including multi-table commits.
    pub async fn resolve(&self, attempt: AttemptId) -> BrewResult<Option<Decision>> {
        self.catalog.resolve(attempt).await
    }

    pub async fn reserve_file_seq(&self, count: u64) -> BrewResult<FileSeqRange> {
        if count == 0 {
            return Err(BrewError::invalid_input("empty file sequence reservation"));
        }
        let range = self.catalog.reserve_file_seq(self.id, count).await?;
        if range.table_id() != self.id {
            return Err(BrewError::corruption(
                "catalog returned another table's range",
            ));
        }
        Ok(range)
    }
}

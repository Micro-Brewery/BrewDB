use crate::{Access, Transaction, TransactionManager, TxnId};
use brew_common::{BrewError, BrewResult, DatabaseId, ErrorKind};
use std::{collections::BTreeMap, fmt, pin::Pin};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SessionState {
    #[default]
    Idle,
    InTransaction,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnState {
    Active,
    Committing,
    Committed,
    OutcomeUnknown,
    Aborting,
    Aborted,
}

/// Session-owned state. The last transaction's ID, outcome and cleanup
/// diagnostic remain available until the next transaction starts.
#[derive(Default)]
pub struct TransactionContext {
    state: SessionState,
    txn: Option<MetaTransaction>,
}

impl fmt::Debug for TransactionContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransactionContext")
            .field("state", &self.state)
            .field("txn_id", &self.txn_id())
            .field("txn_state", &self.txn_state())
            .finish_non_exhaustive()
    }
}

type Completion = Pin<Box<dyn Future<Output = (BrewResult<()>, Option<BrewError>)> + Send>>;

struct MetaTransaction {
    id: TxnId,
    explicit: bool,
    state: TxnState,
    databases: BTreeMap<DatabaseId, Box<dyn Transaction>>,
    writer: Option<DatabaseId>,
    temporary: Option<DatabaseId>,
    pending: Option<Completion>,
    cleanup: Option<BrewError>,
}

impl MetaTransaction {
    fn new(explicit: bool) -> Self {
        Self {
            id: TxnId::new_v7(),
            explicit,
            state: TxnState::Active,
            databases: BTreeMap::new(),
            writer: None,
            temporary: None,
            pending: None,
            cleanup: None,
        }
    }

    async fn enlist(
        &mut self,
        manager: &dyn TransactionManager,
        access: Access,
    ) -> BrewResult<DatabaseId> {
        let id = manager.database_id();
        if id.is_nil() {
            return Err(BrewError::invalid_input("nil database ID"));
        }
        let slot = match access {
            Access::PersistentWrite => Some(&mut self.writer),
            Access::TemporaryWrite => Some(&mut self.temporary),
            Access::Read => None,
        };
        if let Some(slot) = &slot
            && slot.is_some_and(|previous| previous != id)
        {
            return Err(BrewError::unsupported(
                "second database for the same write scope",
            ));
        }
        if let std::collections::btree_map::Entry::Vacant(entry) = self.databases.entry(id) {
            entry.insert(manager.begin(self.id).await?);
        }
        if let Some(slot) = slot {
            *slot = Some(id);
        }
        Ok(id)
    }

    // Keep the entire continuation, including the first decision and every
    // remaining cleanup step, if the caller drops its wait mid-completion.
    fn start_finish(&mut self, commit: bool) {
        self.state = if commit {
            TxnState::Committing
        } else {
            TxnState::Aborting
        };
        let mut databases = std::mem::take(&mut self.databases);
        let writer = self.writer;
        let temporary = self.temporary;
        self.pending = Some(Box::pin(async move {
            let mut cleanup = None;
            let mut result = Ok(());
            if commit {
                if let Some(id) = writer {
                    result = databases.remove(&id).unwrap().commit().await;
                }
                // A shared handle publishes both scopes in the first call.
                // Otherwise publish temporary changes only after durable success.
                if result.is_ok()
                    && let Some(id) = temporary
                    && let Some(tx) = databases.remove(&id)
                {
                    let local = tx.commit().await;
                    if writer.is_some() {
                        cleanup = local.err();
                    } else {
                        result = local;
                    }
                }
            }
            for tx in databases.into_values() {
                if let Err(err) = tx.rollback().await {
                    cleanup.get_or_insert(err);
                }
            }
            (result, cleanup)
        }));
    }

    async fn complete(&mut self) -> BrewResult<()> {
        let (result, cleanup) = self.pending.as_mut().unwrap().await;
        self.pending = None;
        self.cleanup = cleanup;
        if self.state == TxnState::Aborting {
            self.state = TxnState::Aborted;
            return self.cleanup.clone().map_or(Ok(()), Err);
        }
        match result {
            Ok(()) => {
                self.state = TxnState::Committed;
                Ok(())
            }
            Err(err)
                if matches!(
                    err.kind(),
                    ErrorKind::WriteConflict | ErrorKind::ConstraintViolation
                ) =>
            {
                self.state = TxnState::Aborted;
                let id = self.id.as_u128();
                if err.metadata().txn_id.is_some_and(|inner| inner != id) {
                    // Keep the backend identity and diagnostic chain intact.
                    Err(err.clone().with_txn_id(id).with_source(err))
                } else {
                    Err(err.with_txn_id(id))
                }
            }
            Err(err) => {
                self.state = TxnState::OutcomeUnknown;
                Err(
                    BrewError::commit_outcome_unknown(self.id.as_u128(), err.message())
                        .with_source(err),
                )
            }
        }
    }
}

impl TransactionContext {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn state(&self) -> SessionState {
        self.state
    }
    pub fn txn_state(&self) -> Option<TxnState> {
        self.txn.as_ref().map(|tx| tx.state)
    }
    pub fn txn_id(&self) -> Option<TxnId> {
        self.txn.as_ref().map(|tx| tx.id)
    }
    pub fn writer_id(&self) -> Option<DatabaseId> {
        self.txn.as_ref()?.writer
    }
    /// First secondary failure. It cannot invalidate an acknowledged commit.
    pub fn cleanup_error(&self) -> Option<&BrewError> {
        self.txn.as_ref()?.cleanup.as_ref()
    }

    fn start(&mut self, explicit: bool) -> BrewResult<()> {
        if self.state != SessionState::Idle {
            return Err(BrewError::invalid_input("transaction already open"));
        }
        self.txn = Some(MetaTransaction::new(explicit));
        self.state = SessionState::InTransaction;
        Ok(())
    }

    /// Begin an explicit transaction without opening any databases.
    pub fn begin(&mut self) -> BrewResult<()> {
        self.start(true)
    }

    fn active(&mut self) -> BrewResult<&mut MetaTransaction> {
        self.txn
            .as_mut()
            .filter(|tx| tx.state == TxnState::Active)
            .ok_or_else(|| BrewError::invalid_input("no active transaction"))
    }

    /// Call after protocol admission. An idle session uses autocommit.
    pub fn begin_statement(&mut self) -> BrewResult<()> {
        if self.state == SessionState::Idle {
            return self.start(false);
        }
        if !self.active()?.explicit {
            return Err(BrewError::invalid_input(
                "autocommit statement still active",
            ));
        }
        Ok(())
    }

    /// Lazily open or reuse the handle. Any enlistment error aborts the unit.
    /// If the caller abandons a pending begin, it must report cancellation
    /// through `finish_statement` before attempting another operation.
    pub async fn transaction(
        &mut self,
        manager: &dyn TransactionManager,
        access: Access,
    ) -> BrewResult<&mut dyn Transaction> {
        let id = match self.active()?.enlist(manager, access).await {
            Ok(id) => id,
            Err(err) => return Err(self.abort_statement(err).await),
        };
        Ok(self.active()?.databases.get_mut(&id).unwrap().as_mut())
    }

    async fn abort_statement(&mut self, err: BrewError) -> BrewError {
        let tx = self.txn.as_mut().unwrap();
        if tx.explicit {
            self.state = SessionState::Failed;
        }
        tx.start_finish(false);
        let _ = tx.complete().await;
        if !tx.explicit {
            self.state = SessionState::Idle;
        }
        err
    }

    /// Report statement execution errors and cancellation here. Pre-engine
    /// rejections do not enter the statement lifecycle.
    pub async fn finish_statement(&mut self, result: BrewResult<()>) -> BrewResult<()> {
        let tx = self.active()?;
        match result {
            Err(err) if !err.aborts_explicit_transaction() && tx.explicit => Err(err),
            Err(err) => Err(self.abort_statement(err).await),
            Ok(()) if tx.explicit => Ok(()),
            Ok(()) => self.commit().await,
        }
    }

    /// Repeat after cancelling a wait to resume the same completion.
    pub async fn commit(&mut self) -> BrewResult<()> {
        if self.state == SessionState::Failed {
            self.rollback().await?;
            return Err(BrewError::invalid_input(
                "failed transaction was rolled back",
            ));
        }
        let tx = self
            .txn
            .as_mut()
            .ok_or_else(|| BrewError::invalid_input("no transaction"))?;
        match tx.state {
            TxnState::Active => tx.start_finish(true),
            TxnState::Committing => (),
            _ => return Err(BrewError::invalid_input("cannot commit transaction")),
        }
        let result = tx.complete().await;
        self.state = SessionState::Idle;
        result
    }

    pub async fn rollback(&mut self) -> BrewResult<()> {
        let tx = self
            .txn
            .as_mut()
            .ok_or_else(|| BrewError::invalid_input("no transaction"))?;
        match tx.state {
            TxnState::Active => tx.start_finish(false),
            TxnState::Aborting => (),
            TxnState::Aborted if self.state == SessionState::Failed => {
                self.state = SessionState::Idle;
                return Ok(());
            }
            _ => return Err(BrewError::invalid_input("cannot roll back transaction")),
        }
        let result = tx.complete().await;
        self.state = SessionState::Idle;
        result
    }
}

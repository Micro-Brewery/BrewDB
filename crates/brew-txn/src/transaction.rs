use brew_common::{BrewResult, DatabaseId, define_uuid_v7_id};
use std::{any::Any, pin::Pin};

define_uuid_v7_id!(
    /// Engine transaction identity for coordination and outcome resolution (UUIDv7).
    ///
    /// Intentionally does **not** implement `PartialOrd` or `Ord`: `TxnId` must
    /// never be compared to determine visibility order.
    ///
    /// ```compile_fail
    /// use brew_txn::TxnId;
    /// let a = TxnId::new_v7();
    /// let b = TxnId::new_v7();
    /// let _ = a < b;
    /// ```
    TxnId,
    ordered = false
);

/// Executor-independent asynchronous operation on one database.
pub type TxnFuture<'a, T> = Pin<Box<dyn Future<Output = BrewResult<T>> + Send + 'a>>;

/// The trusted caller must declare each operation before accessing the handle.
/// A persistent writer stays enlisted even after a later read or temporary write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Read,
    TemporaryWrite,
    PersistentWrite,
}

/// A known, final backend decision. Absence of a decision remains unresolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Committed,
    Aborted,
}

/// One manager per stable database identity. A cancelled begin must release
/// any partially acquired resources.
pub trait TransactionManager: Send + Sync {
    fn database_id(&self) -> DatabaseId;
    fn begin(&self, txn: TxnId) -> TxnFuture<'_, Box<dyn Transaction>>;
    /// Look up the original transaction on its writer, including after a restart.
    fn resolve(&self, txn: TxnId) -> TxnFuture<'_, Option<Decision>>;
}

/// A database-local handle. Drop releases unpublished resources. Once
/// submitted, publication must survive cancellation of the waiter. Only a
/// definitive rejection may return a write conflict or constraint error.
/// Other commit errors (including fencing) conservatively require resolution.
pub trait Transaction: Any + Send {
    fn commit(self: Box<Self>) -> TxnFuture<'static, ()>;
    fn rollback(self: Box<Self>) -> TxnFuture<'static, ()>;
}

impl dyn Transaction {
    /// Access the implementation without giving away ownership of the handle.
    pub fn downcast_mut<T: Transaction>(&mut self) -> Option<&mut T> {
        (self as &mut dyn Any).downcast_mut()
    }
}

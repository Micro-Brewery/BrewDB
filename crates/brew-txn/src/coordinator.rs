//! The manager owns committed data and the conflict registry. Each connection gets
//! one coordinator with its own snapshot and journal. F is the host's checkpoint task.
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use brew_catalog::{DEFAULT_CATALOG, QualifiedName, TableMeta};
use brew_common::{Error, Field, Result, Value};
use brew_storage::engine::{TxnContext, TxnId};
use brew_storage::{ReadMostly, RowStorage, WriteGuard};
use brew_vector::{Chunk, Vector};

use crate::{
    Marks, ReadSet, State, Transaction,
    journal::Journal,
    merge::merge,
    registry::{self, Board, Clash, Registry},
    serial,
    snapshot::{Open, Snapshot},
    writes::Written,
};

#[derive(Debug)]
pub struct Manager<S, F> {
    state: ReadMostly<S>,
    journal: Mutex<Option<Journal<F>>>,
    registry: Board,
    transactions: AtomicU64,
}

impl<S: State, F> Manager<S, F> {
    pub fn new(state: S, journal: Option<Journal<F>>) -> Arc<Self> {
        Arc::new(Self {
            state: ReadMostly::new(state),
            journal: Mutex::new(journal),
            registry: Board::default(),
            transactions: AtomicU64::new(0),
        })
    }

    pub fn connect(self: &Arc<Self>) -> Coordinator<S, F> {
        Coordinator {
            manager: Arc::clone(self),
            open: Mutex::default(),
            state: ReadMostly::narrow(S::bare()),
            private: AtomicBool::new(false),
            staged: Mutex::default(),
            reads: ReadSet::default(),
            begun: AtomicI64::new(0),
            transaction: AtomicU64::new(0),
            met: AtomicBool::new(false),
            blocked: AtomicU64::new(0),
        }
    }

    pub fn committed(&self) -> WriteGuard<'_, S> {
        self.state.write()
    }

    /// Acquire after the state lock when both are needed.
    pub fn journal(&self) -> MutexGuard<'_, Option<Journal<F>>> {
        self.journal.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // SQL txid_current() and independently publishing storage writers share one ID space.
    fn next_id(&self) -> u64 {
        (self.transactions.fetch_add(1, Ordering::Relaxed) + 1) * 2
    }
}

#[derive(Debug)]
pub struct Coordinator<S, F> {
    manager: Arc<Manager<S, F>>,
    open: Mutex<Option<Open<S>>>,
    state: ReadMostly<S>,
    private: AtomicBool,
    staged: Mutex<Option<Journal<F>>>,
    reads: ReadSet,
    begun: AtomicI64,
    transaction: AtomicU64,
    met: AtomicBool,
    blocked: AtomicU64,
}

impl<S, F> Drop for Coordinator<S, F> {
    fn drop(&mut self) {
        let open = self.open.get_mut().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(snapshot) = open.and_then(|open| open.snapshot) {
            self.manager.registry.end(snapshot.id, false);
        }
    }
}

impl<S: State, F> Coordinator<S, F> {
    pub fn state(&self) -> &ReadMostly<S> {
        if !self.private.load(Ordering::Acquire) {
            self.snapshot();
        }
        if self.private.load(Ordering::Acquire) { &self.state } else { &self.manager.state }
    }

    pub fn reads(&self) -> &ReadSet {
        &self.reads
    }
    pub fn begun(&self) -> i64 {
        self.begun.load(Ordering::Acquire)
    }
    pub fn transaction_id(&self) -> u64 {
        self.transaction.load(Ordering::Relaxed)
    }

    /// Capture the view for a scanner while the caller holds the selected state guard.
    /// An explicit transaction already took its revision under the committed state lock.
    /// An autocommit reader holds that lock now. Never take a new snapshot here.
    pub fn scan_context(&self) -> TxnContext {
        let id = TxnId(self.transaction_id());
        if self.private.load(Ordering::Acquire)
            && let Some(open) = self.open().as_ref()
            && let Some(snapshot) = &open.snapshot
        {
            return TxnContext { id, snapshot_revision: snapshot.at, read_only: open.read_only };
        }
        TxnContext::read_only(id, brew_catalog::revision_now())
    }

    /// Read the transaction status and access mode under one lock.
    pub fn access(&self) -> Option<Access> {
        self.open().as_ref().map(|o| Access { aborted: o.aborted, read_only: o.read_only })
    }

    pub fn watched(&self) -> bool {
        self.registry().watched()
    }

    /// A writer that publishes directly has no way to undo its output.
    pub fn external_write(&self, conflict: bool) -> Result<TxnContext> {
        if self.transacting() || conflict {
            return Err(Error::not_implemented(
                "table writer cannot roll back a published INSERT in a transaction",
            ));
        }
        Ok(TxnContext::read_write(TxnId(self.manager.next_id()), brew_catalog::revision_now()))
    }

    /// A transaction starts at BEGIN, but acquires its snapshot on the first data access.
    pub fn begin(&self, read_only: bool, serializable: bool, start: i64) -> Result<()> {
        let mut open = self.open();
        if open.is_some() {
            return Err(Error::transaction("cannot start a transaction within a transaction"));
        }
        *open = Some(Open::new(read_only));
        self.begun.store(start, Ordering::Release);
        self.reads.begin(serializable);
        Ok(())
    }

    /// The caller serializes publication with file writes. Durability follows publication.
    pub fn finish(&self, commit: bool, workers: usize) -> Result<()> {
        let closed = self.open().take().ok_or_else(|| {
            Error::transaction(if commit {
                "cannot commit - no transaction is active"
            } else {
                "cannot rollback - no transaction is active"
            })
        })?;
        self.begun.store(0, Ordering::Release);
        let reads = self.reads.take();
        let Some(snapshot) = closed.snapshot else { return Ok(()) };
        if !commit || closed.aborted {
            self.discard(snapshot);
            return Ok(());
        }
        self.publish(snapshot, reads, workers)
    }

    /// Assign txid_current() once for an entire explicit block.
    pub fn start_statement(&self) -> Transaction {
        let status = self.block();
        if status == Transaction::Idle {
            self.transaction.store(self.manager.next_id(), Ordering::Relaxed);
        }
        status
    }

    /// Only the first statement may retry on a fresh snapshot. No result from
    /// that snapshot has reached the caller.
    pub fn run_statement<T>(
        &self,
        lock_timeout: Duration,
        run: impl Fn() -> Result<T>,
    ) -> Result<T> {
        let first = !lock_timeout.is_zero()
            && self.open().as_ref().is_none_or(|open| open.snapshot.is_none());
        let deadline = first.then(|| Instant::now() + lock_timeout);
        loop {
            self.met.store(false, Ordering::Release);
            let result = run();
            let met = self.met.swap(false, Ordering::AcqRel);
            if result.is_err() && met && deadline.is_some_and(|end| Instant::now() < end) {
                self.give_up_snapshot();
            } else {
                return result;
            }
        }
    }

    /// Wait only after the attempt has released its state and writer locks.
    pub fn wait_for_holder<T>(
        &self,
        timeout: impl Fn() -> Duration,
        run: impl Fn() -> Result<T>,
    ) -> Result<T> {
        let mut deadline = None;
        loop {
            self.blocked.store(0, Ordering::Release);
            let result = run();
            let holder = self.blocked.swap(0, Ordering::AcqRel);
            if result.is_ok() || holder == 0 {
                return result;
            }
            let end = *deadline.get_or_insert_with(|| Instant::now() + timeout());
            if !self.manager.registry.wait_for(holder, end) {
                return result;
            }
            // This conflict has been handled. Only a new conflict on the next
            // attempt may authorize run_statement to discard the snapshot.
            self.met.store(false, Ordering::Release);
        }
    }

    /// The open transaction, if there is one.
    fn open(&self) -> MutexGuard<'_, Option<Open<S>>> {
        self.open.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a transaction is open, which is what keeps a load from writing the file directly,
    /// since a file that was written cannot be rolled back.
    pub fn transacting(&self) -> bool {
        self.open().is_some()
    }

    /// Marks the open transaction as aborted.
    pub fn abort_block(&self) {
        if let Some(open) = self.open().as_mut() {
            open.aborted = true;
        }
    }

    /// Where the connection is in a transaction block.
    pub fn block(&self) -> Transaction {
        match self.open().as_ref() {
            None => Transaction::Idle,
            Some(open) if open.aborted => Transaction::Aborted,
            Some(_) => Transaction::Open,
        }
    }

    /// Takes the open transaction's snapshot, if it has none, which it does the first time one of
    /// its statements reads or writes anything. That is when the pin takes it too, rather than at
    /// the `BEGIN`.
    ///
    /// The revision is read under the committed catalog's lock, and every commit draws its
    /// revisions under the same lock held for writing, so the snapshot holds exactly the changes
    /// drawn at or below it. The transaction is numbered under that lock too, since a commit only
    /// notes the rows it wrote while some transaction is open to meet them, and one that came
    /// between the snapshot and the numbering would be in neither.
    fn snapshot(&self) {
        if !self.open().as_ref().is_some_and(|open| open.snapshot.is_none()) {
            return;
        }
        let (base, at, id) = {
            let committed = self.manager.state.read();
            let at = brew_catalog::revision_now();
            (committed.clone(), at, self.registry().begin(at))
        };
        let shadow = self.manager.journal().as_ref().map(Journal::shadow);
        let mut open = self.open();
        let Some(open) = open.as_mut().filter(|open| open.snapshot.is_none()) else {
            self.manager.registry.end(id, false);
            return;
        };
        *self.state.write() = base.clone();
        *self.staged.lock().unwrap_or_else(PoisonError::into_inner) = shadow;
        open.snapshot = Some(Snapshot {
            id,
            base,
            at,
            written: std::collections::HashMap::new(),
            renumbered: false,
        });
        self.private.store(true, Ordering::Release);
    }

    fn snapshot_id(&self) -> Option<u64> {
        self.open().as_ref()?.snapshot.as_ref().map(|held| held.id)
    }

    fn registry(&self) -> MutexGuard<'_, Registry> {
        self.manager.registry.lock()
    }

    /// Rolls back what the open transaction did and lets go of its snapshot, leaving it open as
    /// `BEGIN` left it, for its first statement to run again.
    fn give_up_snapshot(&self) {
        let taken = self.open().as_mut().and_then(|open| open.snapshot.take());
        if let Some(snapshot) = taken {
            self.discard(snapshot);
            self.reads.begin(self.reads.active());
        }
    }

    /// Rollback and snapshot retries release claims without taking the committed state lock.
    fn discard(&self, snapshot: Snapshot<S>) {
        *self.state.write() = S::bare();
        self.staged.lock().unwrap_or_else(PoisonError::into_inner).take();
        self.private.store(false, Ordering::Release);
        self.manager.registry.end(snapshot.id, false);
    }

    /// Validate and merge while holding the committed state. Only a successful
    /// merge publishes the transaction's journal and row claims.
    fn publish(
        &self,
        mut snapshot: Snapshot<S>,
        reads: Option<Vec<serial::ReadSetEntry>>,
        workers: usize,
    ) -> Result<()> {
        let mine = std::mem::replace(&mut *self.state.write(), S::bare());
        let staged = self.staged.lock().unwrap_or_else(PoisonError::into_inner).take();
        self.private.store(false, Ordering::Release);
        // A reader is serializable at its snapshot. Reinstalling an unchanged catalog
        // would wait for every committed reader and invalidate their cached plans.
        let changed = mine.catalog().generation() != snapshot.base.catalog().generation();
        if !changed
            && snapshot.written.is_empty()
            && !staged.as_ref().is_some_and(Journal::has_changes)
        {
            self.manager.registry.end(snapshot.id, true);
            return Ok(());
        }
        let mut committed = self.manager.committed();
        let wrote = snapshot.written.keys().copied().collect::<Vec<_>>();
        // A transaction that changed nothing is serializable at its snapshot, see `crate::serial`.
        let reads = reads.filter(|_| changed);
        let blend = self.registry().blends(snapshot.id);
        let merged = self
            .serialized(reads.as_deref(), &snapshot, &committed)
            .and_then(|()| merge(&mut *committed, mine, &mut snapshot, workers, &blend));
        if let Ok(blended) = &merged
            && let Some(staged) = staged
            && let Some(journal) = self.manager.journal().as_mut()
        {
            // Records that number rows the commit found elsewhere would replay onto other rows,
            // so the commit checkpoints instead.
            if snapshot.renumbered {
                journal.dirty();
            } else {
                journal.absorb(staged);
            }
            // The rows as the commit put them together with what others committed since, after
            // the transaction's own records of them, so a replay ends where the commit did.
            for (name, numbers, rows) in blended {
                let fields = committed.catalog().table(name).map(|table| table.columns().to_vec());
                let record = fields.ok().and_then(|fields| {
                    journal.encode_update(&name.schema, &name.table, &fields, numbers, rows)
                });
                journal.stage(record);
            }
        }
        self.manager.registry.end(snapshot.id, merged.is_ok());
        if merged.is_ok() {
            // The snapshot shared the key sets of the tables this transaction wrote, so the keys it
            // added are in runs of their own. With the snapshot gone they go back into one set.
            drop(snapshot);
            for oid in wrote {
                let Some(table) = committed.catalog().tables().find(|table| table.oid() == oid)
                else {
                    continue;
                };
                let name = table.name().clone();
                if let Ok((_, storage)) = committed.table_noting(&name) {
                    storage.settle_keys();
                }
            }
        }
        merged.map(|_| ())
    }

    /// Fails the commit of a serializable transaction that read a row committed since its snapshot,
    /// see [`crate::serial`]. `reads` is what it read, and nothing for a transaction that is not
    /// serializable. Called with the committed state held, so nothing commits in between.
    fn serialized(
        &self,
        reads: Option<&[serial::ReadSetEntry]>,
        snapshot: &Snapshot<S>,
        committed: &S,
    ) -> Result<()> {
        let Some(reads) = reads else { return Ok(()) };
        if committed.catalog().generation() == snapshot.base.catalog().generation() {
            return Ok(());
        }
        let registry = self.registry();
        serial::check(reads, &snapshot.base, committed, |oid| {
            registry.changed_since(oid, snapshot.at)
        })
    }

    /// The log the statement stages its records in: the transaction's own inside one, and the
    /// database's otherwise.
    pub(crate) fn journal(&self) -> MutexGuard<'_, Option<Journal<F>>> {
        if self.private.load(Ordering::Acquire) {
            self.staged.lock().unwrap_or_else(PoisonError::into_inner)
        } else {
            self.manager.journal()
        }
    }

    /// Whether a statement must retain row images for the journal.
    pub fn logs(&self) -> bool {
        self.journal().as_ref().is_some_and(Journal::logs)
    }

    /// A mutation outside the logical log requires a checkpoint on commit.
    pub fn unlogged(&self) {
        if let Some(journal) = self.journal().as_mut() {
            journal.dirty();
        }
    }

    /// Whether rows appended to this table are journaled.
    pub fn journals(&self, name: &QualifiedName) -> bool {
        self.journal().is_some() && name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
    }

    /// Stages the schema change `sql` that just went in as a Ddl record, when `ddl` says it is one
    /// replay can run again. A drop of a name that was not there under `IF EXISTS` is staged too,
    /// and replay finds it not there again.
    pub fn stage_ddl(&self, ddl: bool, sql: &str) {
        if !ddl {
            return;
        }
        let mut journal = self.journal();
        if let Some(journal) = journal.as_mut() {
            let record = journal.encode_ddl(sql);
            journal.stage(record);
        }
    }

    /// Stages rows the input put into `name`, whose columns are `fields`.
    pub(crate) fn stage_rows(&self, name: &QualifiedName, fields: &[Field], rows: &[Vec<Value>]) {
        let mut journal = self.journal();
        let Some(journal) = journal.as_mut() else { return };
        if !name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG) {
            return;
        }
        // Rows whose values are their columns' types already are written as they are. A value
        // that is not is cast on the way into a chunk, as the table took it.
        let typed = rows.iter().all(|row| {
            row.len() == fields.len()
                && row
                    .iter()
                    .zip(fields)
                    .all(|(value, field)| value.is_null() || value.is_of(&field.ty))
        });
        if typed {
            let payload = journal.encode_values(&name.schema, &name.table, fields, rows);
            journal.stage(payload);
            return;
        }
        let columns = fields
            .iter()
            .enumerate()
            .map(|(at, field)| {
                let values = rows.iter().map(|row| row[at].clone()).collect::<Vec<_>>();
                Vector::from_values(field.ty.clone(), &values)
            })
            .collect::<Result<Vec<_>>>();
        let payload = columns.and_then(Chunk::new).ok().and_then(|chunk| {
            journal.encode(&name.schema, &name.table, fields, std::slice::from_ref(&chunk))
        });
        journal.stage(payload);
    }

    /// Refuses rows the open transaction is adding to `name` when a key of theirs was committed
    /// by somebody else since its snapshot, which the pin finds at the statement rather than at
    /// the commit. `mine` is the transaction's state.
    pub(crate) fn refuse_keys_since(
        &self,
        mine: &S,
        name: &QualifiedName,
        chunks: &[Chunk],
    ) -> Result<()> {
        let table = mine.catalog().table(name)?;
        if table.keys().is_empty() && table.indexes().iter().all(|index| !index.unique) {
            return Ok(());
        }
        let oid = table.oid();
        let open = self.open();
        let Some(snapshot) = open.as_ref().and_then(|open| open.snapshot.as_ref()) else {
            return Ok(());
        };
        let Some(before) = snapshot.base.row_storage_by_oid(oid) else {
            return Ok(());
        };
        let mut committed = self.manager.committed();
        let Some(now) = committed.catalog().tables().find(|table| table.oid() == oid) else {
            return Ok(());
        };
        let now = now.name().clone();
        committed.table_noting(&now)?.1.refuse_keys_since(before, chunks)
    }

    /// Check conflicts for rows given as values, which are built into a chunk only when
    /// somebody committed to the table since the snapshot, since that is the only time there is
    /// anything to refuse them for. A load inside a transaction used to build a chunk for every
    /// statement here, a vector for each column of one row.
    pub fn refuse_row_keys_since(
        &self,
        mine: &S,
        name: &QualifiedName,
        rows: &[&[Value]],
    ) -> Result<()> {
        let table = mine.catalog().table(name)?;
        if table.keys().is_empty() && table.indexes().iter().all(|index| !index.unique) {
            return Ok(());
        }
        let oid = table.oid();
        {
            let open = self.open();
            let Some(snapshot) = open.as_ref().and_then(|open| open.snapshot.as_ref()) else {
                return Ok(());
            };
            let Some(before) = snapshot.base.catalog().tables().find(|table| table.oid() == oid)
            else {
                return Ok(());
            };
            let committed = self.manager.committed();
            let Some(now) = committed.catalog().tables().find(|table| table.oid() == oid) else {
                return Ok(());
            };
            if now.revision() == before.revision() {
                return Ok(());
            }
        }
        let columns = table
            .columns()
            .iter()
            .enumerate()
            .map(|(at, field)| {
                let values: Vec<Value> = rows.iter().map(|row| row[at].clone()).collect();
                Vector::from_values(field.ty.clone(), &values)
            })
            .collect::<Result<Vec<_>>>()?;
        self.refuse_keys_since(mine, name, &[Chunk::new(columns)?])
    }

    /// Checks the rows at `flagged` of the table `oid`, which an update or a delete is about to
    /// change, against the rows the other transactions have claimed and the rows committed since
    /// this one's snapshot, and hands back what to claim once the change is in. `None` when no
    /// transaction is open anywhere, which is when nobody could conflict.
    ///
    /// `scanned` is how many rows the scan read and `len` how many the table holds, and when they
    /// differ the row numbers are not the table's and every row is claimed. `columns` are the
    /// columns an update writes when it says, and whether it only adds to them, which a delta does
    /// (see `Marks`), and every column otherwise.
    pub fn claim(
        &self,
        table: &TableMeta,
        storage: &dyn RowStorage,
        delete: bool,
        (flagged, scanned): (&[u64], usize),
        columns: Option<(&[usize], bool)>,
        may_wait: bool,
    ) -> Result<Option<Marks>> {
        let written = |mut marks: Marks| {
            if let Some((columns, delta)) = columns {
                marks.columns = Some(columns.into());
                marks.delta = delta;
            }
            marks
        };
        let oid = table.oid();
        let whole = scanned != storage.rows().len();
        let open = self.open();
        let registry = self.registry();
        let marks = match open.as_ref().and_then(|open| open.snapshot.as_ref()) {
            Some(snapshot) => {
                // A table the transaction created is nobody else's to write.
                let Some((frame, base)) = snapshot.before(table.oid()) else { return Ok(None) };
                let rows = match snapshot.written.get(&table.oid()) {
                    _ if whole => BTreeSet::new(),
                    Some(written) => written.based(flagged, base),
                    None => flagged.iter().copied().filter(|&row| row < base).collect(),
                };
                let marks = written(Marks::rows(frame, rows, whole));
                let clash = registry.clashes(Some(snapshot.id), oid, &marks, snapshot.at);
                self.clashed(&registry, Some(snapshot.id), clash, may_wait, delete)?;
                marks
            }
            None if registry.watched() => {
                let rows = if whole { BTreeSet::new() } else { flagged.iter().copied().collect() };
                let marks = written(Marks::rows(storage.frame(), rows, whole));
                let clash = registry.clashes(None, oid, &marks, u64::MAX);
                self.clashed(&registry, None, clash, may_wait, delete)?;
                marks
            }
            None => return Ok(None),
        };
        Ok(Some(marks))
    }

    /// Fails a write that met `clash`, in the pin's words, and notes the holder for
    /// the caller to wait for when `lock_timeout` and wait-die let the writer `me`
    /// wait.
    fn clashed(
        &self,
        registry: &Registry,
        me: Option<u64>,
        clash: Option<Clash>,
        may_wait: bool,
        delete: bool,
    ) -> Result<()> {
        // A caller that cannot replay its input must not discard its snapshot
        // in run_statement either, even on the first statement.
        if clash.is_some() && may_wait {
            self.met.store(true, Ordering::Release);
        }
        match clash {
            None => Ok(()),
            Some(Clash::Open(holder)) if may_wait && registry.may_wait(me, holder) => {
                self.blocked.store(holder, Ordering::Release);
                Err(registry::conflict(delete))
            }
            Some(_) => Err(registry::conflict(delete)),
        }
    }

    /// Keeps the rows an update or a delete changed as claimed, by this connection's transaction
    /// until it ends, or as committed for the transactions open now.
    pub(crate) fn claimed(&self, oid: i64, marks: Marks) {
        let id = self.snapshot_id();
        let mut registry = self.registry();
        match id {
            Some(id) => registry.mark(id, oid, marks),
            None => registry.committed(oid, marks),
        }
    }

    /// Notes what a statement of this connection's transaction wrote to the table `oid`, for its
    /// commit. Nothing outside a transaction.
    pub(crate) fn wrote(&self, oid: i64, note: impl FnOnce(&mut Written, u64)) {
        let mut open = self.open();
        if let Some(snapshot) = open.as_mut().and_then(|open| open.snapshot.as_mut()) {
            let (written, base) = snapshot.written(oid);
            note(written, base);
        }
    }

    /// Refuses a table named `name` when another open transaction created one of that name, in the
    /// pin's words.
    pub fn creating(&self, name: &QualifiedName) -> Result<()> {
        let id = self.snapshot_id();
        if self.registry().creating(id, name) {
            return Err(registry::create_conflict(name));
        }
        Ok(())
    }

    /// Refuses an alter of `name`, or a trigger on it, when another open transaction altered it or
    /// made a trigger on it, in the pin's words.
    pub fn altering(&self, name: &QualifiedName) -> Result<()> {
        let id = self.snapshot_id();
        if self.registry().holding(id, name) {
            return Err(registry::alter_conflict(name));
        }
        Ok(())
    }

    /// Notes that this connection's transaction altered the table `name` or made a trigger on it.
    pub fn held(&self, name: QualifiedName) {
        let id = self.snapshot_id();
        if let Some(id) = id {
            self.registry().hold(id, name);
        }
    }

    /// Notes that this connection's transaction created a table named `name`.
    pub fn created(&self, name: QualifiedName) {
        let id = self.snapshot_id();
        if let Some(id) = id {
            self.registry().create(id, name);
        }
    }

    /// Whether this connection's transaction has written anything, `mine` being its state.
    pub fn changed_locally(&self, mine: &S) -> bool {
        self.open().as_ref().and_then(|open| open.snapshot.as_ref()).is_some_and(|snapshot| {
            mine.catalog().generation() != snapshot.base.catalog().generation()
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Access {
    pub aborted: bool,
    pub read_only: bool,
}

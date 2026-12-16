//! Connection transaction coordination: snapshots, conflict checking, commit, and retry.

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::{MutexGuard, PoisonError};
use std::time::Instant;

use brew_catalog::{DEFAULT_CATALOG, QualifiedName, TableMeta};
use brew_common::{Error, Field, Result, Value};
use brew_logical_planner::bind::Parameters;
use brew_parser::ast;
use brew_parser::statement::{SqlStatement, StatementKind};
use brew_storage::RowStorage;
use brew_vector::{Chunk, Vector};

use crate::journal::Journal;
use crate::result::QueryResult;
use crate::state::DatabaseState;
use crate::txn::{self, Open, Registry};

use crate::database::*;
use crate::query::{parse_statements, single_statement};

impl Shared {
    /// Applies the session's public error rendering mode at the API boundary.
    pub(crate) fn process_error(&self, error: Error) -> Error {
        if self.session().semantics().errors_as_json() { error.into_json() } else { error }
    }
}

impl Shared {
    /// Takes the open transaction's snapshot, if it has none, which it does the first time one of
    /// its statements reads or writes anything. That is when the pin takes it too, rather than at
    /// the `BEGIN`.
    ///
    /// The revision is read under the committed catalog's lock, and every commit draws its
    /// revisions under the same lock held for writing, so the snapshot holds exactly the changes
    /// drawn at or below it. The transaction is numbered under that lock too, since a commit only
    /// notes the rows it wrote while some transaction is open to meet them, and one that came
    /// between the snapshot and the numbering would be in neither.
    pub(crate) fn snapshot(&self) {
        if !self.open().as_ref().is_some_and(|open| open.snapshot.is_none()) {
            return;
        }
        let (base, at, id) = {
            let committed = self.instance.state.read();
            let at = brew_catalog::revision_now();
            (committed.clone(), at, self.registry().begin(at))
        };
        let shadow = self.committed_journal().as_ref().map(Journal::shadow);
        let mut open = self.open();
        let Some(open) = open.as_mut().filter(|open| open.snapshot.is_none()) else {
            self.instance.registry.end(id, false);
            return;
        };
        *self.conn.state.write() = base.clone();
        *self.conn.staged.lock().unwrap_or_else(PoisonError::into_inner) = shadow;
        open.snapshot = Some(txn::Snapshot {
            id,
            base,
            at,
            written: std::collections::HashMap::new(),
            renumbered: false,
        });
        self.conn.private.store(true, Ordering::Release);
    }
}

impl Shared {
    pub(crate) fn registry(&self) -> MutexGuard<'_, Registry> {
        self.instance.registry.lock()
    }
}

impl Shared {
    /// Runs a statement under whatever transaction is open, a prepared one as much as one given as
    /// text.
    ///
    /// A transaction a statement failed in is aborted, and until it is closed every statement but
    /// the one closing it is refused with the pin's sentence. A statement that did not parse leaves
    /// the transaction as it was, because on the pin it never reached one.
    pub(crate) fn in_transaction(
        &self,
        sql: &str,
        run: impl Fn() -> Result<QueryResult>,
    ) -> Result<QueryResult> {
        // A statement outside a block is a transaction of its own, and one that opens a block
        // begins the transaction the statements in it run in, so each takes the next number.
        // The pin counts the start and the commit of a transaction on one clock and answers
        // `txid_current()` with the start, which goes up by two from one transaction to the next,
        // so the numbers here go up the same way.
        if self.open().is_none() {
            let begun = self.instance.transactions.fetch_add(1, Ordering::Relaxed) + 1;
            self.conn.transaction.store(begun * 2, Ordering::Relaxed);
        }
        let aborted = self.open().as_ref().is_some_and(|open| open.aborted);
        if aborted && crate::syntax::statement_kind(sql) != Some("TransactionStatement") {
            // The pin binds before it looks at the transaction, so a statement that would not bind
            // anyway says why rather than that the transaction is aborted.
            let session = self.session();
            let stmts = parse_statements(&session, sql)?;
            let bound = single_statement(&stmts).and_then(|stmt| {
                self.bind_sql_statement(stmt, &self.read(), &Parameters::default(), &session)
            });
            if let Err(error) = bound
                && matches!(
                    error.code(),
                    brew_common::ErrorCode::Binder | brew_common::ErrorCode::Catalog
                )
            {
                return Err(error);
            }
            return Err(Error::transaction("Current transaction is aborted (please ROLLBACK)"));
        }
        // The first statement of a transaction that meets a row another one holds or committed
        // since the snapshot gives the snapshot up and runs again with a new one, once the other
        // is done, since the client has seen nothing under the old one. That is the transaction
        // begun a little later, which snapshot isolation allows, section 8.7 of the concurrency
        // spec. Without waiting there is no retry, as on the pin. A statement outside a block is
        // the first statement of its own transaction, and it meets a row committed since its
        // snapshot when the holder commits between the snapshot and the write reaching the row.
        let lock_timeout = self.config_snapshot().lock_timeout();
        let first = !lock_timeout.is_zero()
            && self.open().as_ref().is_none_or(|open| open.snapshot.is_none());
        let deadline = first.then(|| Instant::now() + lock_timeout);
        let result = loop {
            self.conn.met.store(false, Ordering::Release);
            let result = run();
            let met = self.conn.met.swap(false, Ordering::AcqRel);
            match deadline {
                Some(deadline) if result.is_err() && met && Instant::now() < deadline => {
                    self.give_up_snapshot()?;
                }
                _ => break result,
            }
        };
        let aborts = result.as_ref().err().is_some_and(|error| self.aborts(error));
        if aborts && let Some(open) = self.open().as_mut() {
            open.aborted = true;
        }
        result
    }
}

impl Shared {
    /// Rolls back what the open transaction did and lets go of its snapshot, leaving it open as
    /// `BEGIN` left it, for its first statement to run again.
    pub(crate) fn give_up_snapshot(&self) -> Result<()> {
        let taken = self.open().as_mut().and_then(|open| open.snapshot.take());
        match taken {
            Some(snapshot) => {
                let serializable = self.conn.reads.noting();
                let closed = Open { snapshot: Some(snapshot), ..Open::new(false) };
                let closed = self.close_transaction(closed, false);
                // Closing let go of what it read, and the statement reads it all again.
                self.conn.reads.begin(serializable);
                closed
            }
            None => Ok(()),
        }
    }
}

impl Shared {
    /// Whether `error` from a statement aborts the transaction it ran in.
    ///
    /// A statement brew does not run yet leaves the transaction open. The pin would have run it,
    /// so aborting here would turn one gap into a refusal of everything after it. Under
    /// `SYNTACTIC_ERRORS_DO_NOT_INVALIDATE` a binder or catalog error leaves it open too, and on
    /// the pin that goes by the kind of error rather than by where it was raised, so a `CREATE
    /// TABLE` of a name that is taken leaves it open and a failed cast does not.
    pub(crate) fn aborts(&self, error: &Error) -> bool {
        let keeps = self
            .config_snapshot()
            .config
            .text("default_transaction_invalidation_policy")
            .is_ok_and(|value| value.eq_ignore_ascii_case("SYNTACTIC_ERRORS_DO_NOT_INVALIDATE"));
        match error.code() {
            brew_common::ErrorCode::Parser | brew_common::ErrorCode::NotImplemented => false,
            brew_common::ErrorCode::Binder | brew_common::ErrorCode::Catalog => !keeps,
            _ => true,
        }
    }
}

impl Shared {
    /// Marks the open transaction as aborted.
    pub(crate) fn abort_block(&self) {
        if let Some(open) = self.open().as_mut() {
            open.aborted = true;
        }
    }
}

impl Shared {
    /// Where the connection is in a transaction block.
    pub(crate) fn block(&self) -> crate::connection::Transaction {
        use crate::connection::Transaction;
        match self.open().as_ref() {
            None => Transaction::Idle,
            Some(open) if open.aborted => Transaction::Aborted,
            Some(_) => Transaction::Open,
        }
    }
}

impl Shared {
    /// The open transaction, if there is one.
    pub(crate) fn open(&self) -> MutexGuard<'_, Option<Open>> {
        self.conn.open.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Shared {
    /// The log the statement stages its records in: the transaction's own inside one, and the
    /// database's otherwise.
    pub(crate) fn journal(&self) -> MutexGuard<'_, Option<Journal>> {
        if self.conn.private.load(Ordering::Acquire) {
            self.conn.staged.lock().unwrap_or_else(PoisonError::into_inner)
        } else {
            self.committed_journal()
        }
    }
}

impl Shared {
    /// Whether rows put into `name` are staged for the log, which is what [`Self::stage_rows`] does
    /// with them.
    pub(crate) fn journals(&self, name: &QualifiedName) -> bool {
        self.journal().is_some() && name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
    }
}

impl Shared {
    /// Stages rows [`Database::append`] put into `name`, whose columns are `fields`.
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
}

impl Shared {
    /// Stages the schema change `sql` that just went in as a Ddl record, when `ddl` says it is one
    /// replay can run again. A drop of a name that was not there under `IF EXISTS` is staged too,
    /// and replay finds it not there again.
    pub(crate) fn stage_ddl(&self, ddl: bool, sql: &str) {
        if !ddl {
            return;
        }
        let mut journal = self.journal();
        if let Some(journal) = journal.as_mut() {
            let record = journal.encode_ddl(sql);
            journal.stage(record);
        }
    }
}

impl Shared {
    /// `BEGIN`, `COMMIT` or `ROLLBACK`, with the pin's refusals for the ones that do not fit.
    ///
    /// Called without the catalog held, because a commit takes the committed catalog to put the
    /// transaction's into it.
    pub(crate) fn transaction(
        &self,
        kind: ast::Transaction,
        query: &crate::query::Query<'_>,
    ) -> Result<QueryResult> {
        let mut open = self.open();
        match kind {
            ast::Transaction::Begin { read_only, serializable } => {
                if open.is_some() {
                    return Err(Error::transaction(
                        "cannot start a transaction within a transaction",
                    ));
                }
                *open = Some(Open::new(read_only));
                // The transaction begins when the client sent the statement, as in PostgreSQL.
                self.conn.begun.store(query.statement_start(), Ordering::Release);
                self.conn.reads.begin(serializable);
            }
            ast::Transaction::Commit => {
                let Some(closed) = open.take() else {
                    return Err(Error::transaction("cannot commit - no transaction is active"));
                };
                self.conn.begun.store(0, Ordering::Release);
                drop(open);
                let commit = !closed.aborted;
                self.close_transaction(closed, commit)?;
            }
            ast::Transaction::Rollback => {
                let Some(closed) = open.take() else {
                    return Err(Error::transaction("cannot rollback - no transaction is active"));
                };
                self.conn.begun.store(0, Ordering::Release);
                drop(open);
                self.close_transaction(closed, false)?;
            }
        }
        Ok(QueryResult::empty())
    }
}

impl Shared {
    /// Ends a transaction, putting what it did into the committed catalog when `commit` says so and
    /// it fits, and dropping it otherwise. The records it staged go to the database's log with it,
    /// for [`Shared::settle`] to write.
    ///
    /// # Errors
    ///
    /// A commit that conflicts with one made since the snapshot, which then rolls back.
    pub(crate) fn close_transaction(&self, closed: Open, commit: bool) -> Result<()> {
        let reads = self.conn.reads.take();
        let Some(mut snapshot) = closed.snapshot else { return Ok(()) };
        let mine = std::mem::replace(&mut *self.conn.state.write(), DatabaseState::bare());
        let staged = self.conn.staged.lock().unwrap_or_else(PoisonError::into_inner).take();
        self.conn.private.store(false, Ordering::Release);
        let mut committed = self.committed();
        let wrote = snapshot.written.keys().copied().collect::<Vec<_>>();
        // A transaction that changed nothing is serializable at its snapshot, see `crate::txn::serial`.
        let reads =
            reads.filter(|_| mine.catalog.generation() != snapshot.base.catalog.generation());
        let merged = if commit {
            let workers = self.budget().pool.threads();
            let blend = self.registry().blends(snapshot.id);
            self.serialized(reads.as_deref(), &snapshot, &committed)
                .and_then(|()| txn::merge(&mut committed, mine, &mut snapshot, workers, &blend))
        } else {
            Ok(Vec::new())
        };
        if commit
            && let Ok(blended) = &merged
            && let Some(staged) = staged
            && let Some(journal) = self.committed_journal().as_mut()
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
                let fields = committed.catalog.table(name).map(|table| table.columns().to_vec());
                let record = fields.ok().and_then(|fields| {
                    journal.encode_update(&name.schema, &name.table, &fields, numbers, rows)
                });
                journal.stage(record);
            }
        }
        self.instance.registry.end(snapshot.id, commit && merged.is_ok());
        if commit && merged.is_ok() {
            // The snapshot shared the key sets of the tables this transaction wrote, so the keys it
            // added are in runs of their own. With the snapshot gone they go back into one set.
            drop(snapshot);
            for oid in wrote {
                let Some(table) = committed.catalog.tables().find(|table| table.oid() == oid)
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
}

impl Shared {
    /// Fails the commit of a serializable transaction that read a row committed since its snapshot,
    /// see [`crate::txn::serial`]. `reads` is what it read, and nothing for a transaction that is not
    /// serializable. Called with the committed state held, so nothing commits in between.
    pub(crate) fn serialized(
        &self,
        reads: Option<&[txn::serial::Read]>,
        snapshot: &txn::Snapshot,
        committed: &DatabaseState,
    ) -> Result<()> {
        let Some(reads) = reads else { return Ok(()) };
        if committed.catalog.generation() == snapshot.base.catalog.generation() {
            return Ok(());
        }
        let registry = self.registry();
        txn::serial::check(reads, &snapshot.base, committed, |oid| {
            registry.changed_since(oid, snapshot.at)
        })
    }
}

impl Shared {
    /// Refuses rows the open transaction is adding to `name` when a key of theirs was committed
    /// by somebody else since its snapshot, which the pin finds at the statement rather than at
    /// the commit. `mine` is the transaction's state.
    pub(crate) fn refuse_keys_since(
        &self,
        mine: &DatabaseState,
        name: &QualifiedName,
        chunks: &[Chunk],
    ) -> Result<()> {
        let table = mine.catalog.table(name)?;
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
        let mut committed = self.committed();
        let Some(now) = committed.catalog.tables().find(|table| table.oid() == oid) else {
            return Ok(());
        };
        let now = now.name().clone();
        committed.table_noting(&now)?.1.refuse_keys_since(before, chunks)
    }
}

impl Shared {
    /// [`Self::refuse_keys_since`] for rows given as values, which are built into a chunk only when
    /// somebody committed to the table since the snapshot, since that is the only time there is
    /// anything to refuse them for. A load inside a transaction used to build a chunk for every
    /// statement here, a vector for each column of one row.
    pub(crate) fn refuse_row_keys_since(
        &self,
        mine: &DatabaseState,
        name: &QualifiedName,
        rows: &[&[Value]],
    ) -> Result<()> {
        let table = mine.catalog.table(name)?;
        if table.keys().is_empty() && table.indexes().iter().all(|index| !index.unique) {
            return Ok(());
        }
        let oid = table.oid();
        {
            let open = self.open();
            let Some(snapshot) = open.as_ref().and_then(|open| open.snapshot.as_ref()) else {
                return Ok(());
            };
            let Some(before) = snapshot.base.catalog.tables().find(|table| table.oid() == oid)
            else {
                return Ok(());
            };
            let committed = self.committed();
            let Some(now) = committed.catalog.tables().find(|table| table.oid() == oid) else {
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
}

impl Shared {
    /// Checks the rows at `flagged` of the table `oid`, which an update or a delete is about to
    /// change, against the rows the other transactions have claimed and the rows committed since
    /// this one's snapshot, and hands back what to claim once the change is in. `None` when no
    /// transaction is open anywhere, which is when nobody could conflict.
    ///
    /// `scanned` is how many rows the scan read and `len` how many the table holds, and when they
    /// differ the row numbers are not the table's and every row is claimed. `columns` are the
    /// columns an update writes when it says, and whether it only adds to them, which a delta does
    /// (see `txn::Marks`), and every column otherwise.
    pub(crate) fn claim(
        &self,
        table: &TableMeta,
        storage: &dyn RowStorage,
        delete: bool,
        (flagged, scanned): (&[u64], usize),
        columns: Option<(&[usize], bool)>,
    ) -> Result<Option<txn::Marks>> {
        let written = |mut marks: txn::Marks| {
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
                let marks = written(txn::Marks::rows(frame, rows, whole));
                let clash = registry.clashes(Some(snapshot.id), oid, &marks, snapshot.at);
                self.clashed(&registry, Some(snapshot.id), clash, delete)?;
                marks
            }
            None if registry.watched() => {
                let rows = if whole { BTreeSet::new() } else { flagged.iter().copied().collect() };
                let marks = written(txn::Marks::rows(storage.frame(), rows, whole));
                let clash = registry.clashes(None, oid, &marks, u64::MAX);
                self.clashed(&registry, None, clash, delete)?;
                marks
            }
            None => return Ok(None),
        };
        Ok(Some(marks))
    }
}

impl Shared {
    /// Fails a write that met `clash`, in the pin's words, and notes the holder for
    /// [`Shared::execute_ast`] to wait for when `lock_timeout` and wait-die let the writer `me`
    /// wait.
    pub(crate) fn clashed(
        &self,
        registry: &Registry,
        me: Option<u64>,
        clash: Option<txn::Clash>,
        delete: bool,
    ) -> Result<()> {
        if clash.is_some() {
            self.conn.met.store(true, Ordering::Release);
        }
        match clash {
            None => Ok(()),
            Some(txn::Clash::Open(holder))
                if !self.config_snapshot().lock_timeout().is_zero()
                    && registry.may_wait(me, holder) =>
            {
                self.conn.blocked.store(holder, Ordering::Release);
                Err(txn::conflict(delete))
            }
            Some(_) => Err(txn::conflict(delete)),
        }
    }
}

impl Shared {
    /// Keeps the rows an update or a delete changed as claimed, by this connection's transaction
    /// until it ends, or as committed for the transactions open now.
    pub(crate) fn claimed(&self, oid: i64, marks: txn::Marks) {
        let id = self.open().as_ref().and_then(|open| open.snapshot.as_ref()).map(|held| held.id);
        let mut registry = self.registry();
        match id {
            Some(id) => registry.mark(id, oid, marks),
            None => registry.committed(oid, marks),
        }
    }
}

impl Shared {
    /// Notes what a statement of this connection's transaction wrote to the table `oid`, for its
    /// commit. Nothing outside a transaction.
    pub(crate) fn wrote(&self, oid: i64, note: impl FnOnce(&mut txn::Written, u64)) {
        let mut open = self.open();
        if let Some(snapshot) = open.as_mut().and_then(|open| open.snapshot.as_mut()) {
            let (written, base) = snapshot.written(oid);
            note(written, base);
        }
    }
}

impl Shared {
    /// Refuses a table named `name` when another open transaction created one of that name, in the
    /// pin's words.
    pub(crate) fn creating(&self, name: &QualifiedName) -> Result<()> {
        let id = self.open().as_ref().and_then(|open| open.snapshot.as_ref()).map(|held| held.id);
        if self.registry().creating(id, name) {
            return Err(txn::create_conflict(name));
        }
        Ok(())
    }
}

impl Shared {
    /// Refuses an alter of `name`, or a trigger on it, when another open transaction altered it or
    /// made a trigger on it, in the pin's words.
    pub(crate) fn altering(&self, name: &QualifiedName) -> Result<()> {
        let id = self.open().as_ref().and_then(|open| open.snapshot.as_ref()).map(|held| held.id);
        if self.registry().holding(id, name) {
            return Err(txn::alter_conflict(name));
        }
        Ok(())
    }
}

impl Shared {
    /// Notes that this connection's transaction altered the table `name` or made a trigger on it.
    pub(crate) fn held(&self, name: QualifiedName) {
        let id = self.open().as_ref().and_then(|open| open.snapshot.as_ref()).map(|held| held.id);
        if let Some(id) = id {
            self.registry().hold(id, name);
        }
    }
}

impl Shared {
    /// Notes that this connection's transaction created a table named `name`.
    pub(crate) fn created(&self, name: QualifiedName) {
        let id = self.open().as_ref().and_then(|open| open.snapshot.as_ref()).map(|held| held.id);
        if let Some(id) = id {
            self.registry().create(id, name);
        }
    }
}

impl Shared {
    /// Whether this connection's transaction has written anything, `mine` being its state.
    pub(crate) fn changed_locally(&self, mine: &DatabaseState) -> bool {
        self.open()
            .as_ref()
            .and_then(|open| open.snapshot.as_ref())
            .is_some_and(|snapshot| mine.catalog.generation() != snapshot.base.catalog.generation())
    }
}

impl Shared {
    /// Whether a trigger was ever made here. A write that can fire one goes the long way, which
    /// runs the triggers.
    pub(crate) fn triggered(&self) -> bool {
        self.instance.triggered.load(Ordering::Acquire)
    }
}

impl Shared {
    /// Whether a transaction is open, which is what keeps a load from writing the file directly,
    /// since a file that was written cannot be rolled back.
    pub(crate) fn transacting(&self) -> bool {
        self.open().is_some()
    }
}

impl Shared {
    /// Whether `ast` touches only the open transaction's own catalog and log, and so runs without
    /// the writer lock, beside the statements of other connections rather than behind them. That
    /// is a query, an insert, an update or a delete inside a transaction. Neither streams into the
    /// file there, and what they did reaches the committed catalog at `COMMIT`, which takes the
    /// lock. Everything else still takes it: a schema change, which the committed catalog will
    /// have to hold, and anything that writes the file or ends the transaction.
    pub(crate) fn private_statement(&self, stmts: &[Box<dyn SqlStatement>]) -> bool {
        self.transacting()
            && stmts.iter().all(|statement| {
                matches!(
                    statement.kind(),
                    StatementKind::Select
                        | StatementKind::Insert
                        | StatementKind::Update
                        | StatementKind::Delete
                )
            })
    }
}

impl Shared {
    /// Whether `stmts` is a statement outside a transaction that runs as a transaction of its own,
    /// so it finds and changes its rows without the writer lock: an update or a delete, which can
    /// scan a whole table and would keep every other writer waiting for that long.
    pub(crate) fn implicit_statement(&self, stmts: &[Box<dyn SqlStatement>]) -> bool {
        // An insert stays on the writer lock: appends under it are cheaper than a snapshot each,
        // and they never hold the lock long enough to keep a reader waiting.
        let [statement] = stmts else { return false };
        matches!(statement.kind(), StatementKind::Update | StatementKind::Delete)
            && self.instance.writable
            && !self.transacting()
    }
}

impl Shared {
    /// Whether `stmts` is one query outside a transaction, which reads its rows under the catalog
    /// and changes none, so it needs no writer lock while it runs. A `WITH` that changes rows, a
    /// pivot and a trigger take their own paths before this is asked.
    pub(crate) fn reading_statement(&self, stmts: &[Box<dyn SqlStatement>]) -> bool {
        matches!(stmts, [statement] if statement.kind() == StatementKind::Select)
            && !self.transacting()
    }
}

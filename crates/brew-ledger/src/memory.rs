use crate::metrics::{ActiveView, LedgerMetrics, Operation};
use crate::{
    Decision, Key, Ledger, LedgerFuture, LedgerRead, LedgerTransaction, Record, Revision,
    ScanOptions, ScanResult, WriteOp,
};
use brew_common::metrics::MetricsRegistry;
use brew_common::{AttemptId, BrewError, BrewResult};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    num::NonZeroU64,
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Arc, Mutex, MutexGuard},
};

/// Volatile metadata store. Each instance starts empty and is independent.
/// Snapshots share immutable records. Original operations (including payloads)
/// and decisions remain resident for idempotency until the ledger and its
/// transactions are dropped. There is no restart recovery.
#[derive(Default)]
pub struct MemoryLedger {
    state: Arc<Mutex<State>>,
    metrics: LedgerMetrics,
}

impl std::fmt::Debug for MemoryLedger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryLedger").finish_non_exhaustive()
    }
}

impl MemoryLedger {
    /// Construct an empty store with no shared or persistent state.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enable operation observations on this ledger before sharing it.
    pub fn with_metrics(mut self, registry: &mut MetricsRegistry) -> BrewResult<Self> {
        self.metrics = LedgerMetrics::register(registry, "memory", false)?;
        Ok(self)
    }
    fn lock(&self) -> BrewResult<MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| BrewError::internal("memory ledger lock poisoned"))
    }
}

#[derive(Default)]
struct State {
    attempts: HashMap<AttemptId, (Intent, Decision)>,
    current: Snapshot,
    active: BTreeMap<Option<Revision>, usize>,
    // A missing key can be created and deleted while a transaction is open.
    // Track the last deletion only while older transactions could observe it.
    deleted: BTreeMap<Key, Revision>,
}

impl State {
    fn evaluate(&self, at: Option<Revision>, intent: &Intent) -> BrewResult<Decision> {
        for key in intent.reads.keys.iter().chain(intent.ops.keys()) {
            if self.current.revision_of(key) > at || self.deleted.get(key).copied() > at {
                return Ok(Decision::Conflict);
            }
        }
        for prefix in &intent.reads.prefixes {
            let matches =
                |k: &Key| k.namespace == prefix.namespace && k.key.starts_with(&prefix.key);
            if self
                .current
                .records
                .range(prefix..)
                .take_while(|(k, _)| matches(k))
                .any(|(_, r)| r.revision > at)
                || self
                    .deleted
                    .range(prefix..)
                    .take_while(|(k, _)| matches(k))
                    .any(|(_, r)| Some(*r) > at)
            {
                return Ok(Decision::Conflict);
            }
        }
        for (key, op) in &intent.ops {
            if self.current.revision_of(key) != op.expected() {
                return Ok(Decision::Conflict);
            }
        }
        let next = self
            .current
            .at
            .map_or(0, |r| r.0.get())
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or_else(|| BrewError::invalid_input("revision exhausted"))?;
        Ok(Decision::Committed(Revision(next)))
    }

    fn publish(
        &mut self,
        attempt: AttemptId,
        at: Option<Revision>,
        intent: Intent,
    ) -> BrewResult<(Decision, bool)> {
        if let Some((original, decision)) = self.attempts.get(&attempt) {
            if original != &intent {
                return Err(BrewError::invalid_input("attempt intent mismatch"));
            }
            return Ok((*decision, true));
        }
        let outcome = self.evaluate(at, &intent)?;
        if let Decision::Committed(revision) = outcome {
            self.current.at = Some(revision);
            let records = Arc::make_mut(&mut self.current.records);
            for (key, op) in &intent.ops {
                match op {
                    WriteOp::Check(_) => continue,
                    WriteOp::Put { value, .. } => {
                        self.deleted.remove(key);
                        records.insert(
                            key.clone(),
                            Arc::new(Record {
                                revision: Some(revision),
                                value: value.clone(),
                            }),
                        );
                    }
                    WriteOp::Delete(_) => {
                        records.remove(key);
                        self.deleted.insert(key.clone(), revision);
                    }
                }
            }
        }
        self.attempts.insert(attempt, (intent, outcome));
        Ok((outcome, false))
    }
}

#[derive(Clone, Default)]
struct Snapshot {
    at: Option<Revision>,
    records: Arc<BTreeMap<Key, Arc<Record>>>,
}

impl Snapshot {
    fn revision_of(&self, key: &Key) -> Option<Revision> {
        self.records.get(key).and_then(|r| r.revision)
    }

    fn read(&self, key: &Key, ops: &BTreeMap<Key, WriteOp>) -> Option<Record> {
        match ops.get(key) {
            None | Some(WriteOp::Check(_)) => self.records.get(key).map(|r| (**r).clone()),
            Some(WriteOp::Put { value, .. }) => Some(Record {
                revision: None,
                value: value.clone(),
            }),
            Some(WriteOp::Delete(_)) => None,
        }
    }

    fn scan(&self, options: &ScanOptions, ops: &BTreeMap<Key, WriteOp>) -> ScanResult {
        let mut page = ScanResult {
            revision: self.at,
            entries: Vec::new(),
            next_after: None,
        };
        let bound = Key {
            namespace: options.namespace,
            key: options.after.as_ref().unwrap_or(&options.prefix).clone(),
        };
        let start = if options.after.is_some() {
            Excluded(bound)
        } else {
            Included(bound)
        };
        // Merge both ordered key streams, preferring the overlay on equal keys.
        let mut stored = self
            .records
            .range((start.clone(), Unbounded))
            .map(|(k, _)| k)
            .peekable();
        let mut staged = ops.range((start, Unbounded)).map(|(k, _)| k).peekable();
        while let Some(key) = stored
            .peek()
            .into_iter()
            .chain(staged.peek())
            .copied()
            .min()
        {
            if key.namespace != options.namespace || !key.key.starts_with(&options.prefix) {
                break;
            }
            if stored.peek() == Some(&key) {
                stored.next();
            }
            if staged.peek() == Some(&key) {
                staged.next();
            }
            let Some(record) = self.read(key, ops) else {
                continue;
            };
            if page.entries.len() == options.limit {
                page.next_after = page.entries.last().map(|(k, _)| k.key.clone());
                break;
            }
            page.entries.push((key.clone(), record));
        }
        page
    }
}

#[derive(Default, PartialEq, Eq)]
struct Reads {
    keys: BTreeSet<Key>,
    prefixes: BTreeSet<Key>,
}

#[derive(PartialEq, Eq)]
struct Intent {
    reads: Reads,
    ops: BTreeMap<Key, WriteOp>,
}

// Kept alive through validation, including while an unpolled commit is held.
struct Registration {
    _active: ActiveView,
    ledger: MemoryLedger,
    at: Option<Revision>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let Ok(mut state) = self.ledger.lock() else {
            return;
        };
        let Some(count) = state.active.get_mut(&self.at) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            state.active.remove(&self.at);
            if let Some((&oldest, _)) = state.active.first_key_value() {
                if oldest > self.at {
                    state.deleted.retain(|_, rev| Some(*rev) > oldest);
                }
            } else {
                state.deleted.clear();
            }
        }
    }
}

struct Transaction {
    registration: Registration,
    view: Snapshot,
    attempt: AttemptId,
    reads: Mutex<Reads>,
    ops: BTreeMap<Key, WriteOp>,
    failed: bool,
}

struct ReadView {
    view: Snapshot,
    metrics: LedgerMetrics,
    _active: ActiveView,
}
impl LedgerRead for ReadView {
    fn get<'a>(&'a self, key: &'a Key) -> LedgerFuture<'a, Option<Record>> {
        Box::pin(self.metrics.observe(Operation::Get, async move {
            key.validate()?;
            Ok(self.view.records.get(key).map(|v| (**v).clone()))
        }))
    }
    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult> {
        Box::pin(self.metrics.observe(Operation::Scan, async move {
            options.validate()?;
            Ok(self.view.scan(options, &BTreeMap::new()))
        }))
    }
}

impl Transaction {
    fn reads(&self) -> BrewResult<MutexGuard<'_, Reads>> {
        self.reads
            .lock()
            .map_err(|_| BrewError::internal("ledger read set poisoned"))
    }
}

impl LedgerRead for Transaction {
    fn get<'a>(&'a self, key: &'a Key) -> LedgerFuture<'a, Option<Record>> {
        Box::pin(
            self.registration
                .ledger
                .metrics
                .observe(Operation::Get, async move {
                    key.validate()?;
                    self.reads()?.keys.insert(key.clone());
                    Ok(self.view.read(key, &self.ops))
                }),
        )
    }

    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult> {
        Box::pin(
            self.registration
                .ledger
                .metrics
                .observe(Operation::Scan, async move {
                    options.validate()?;
                    self.reads()?.prefixes.insert(Key {
                        namespace: options.namespace,
                        key: options.prefix.clone(),
                    });
                    Ok(self.view.scan(options, &self.ops))
                }),
        )
    }
}

impl LedgerTransaction for Transaction {
    fn revision(&self) -> Option<Revision> {
        self.view.at
    }

    fn apply(&mut self, key: Key, op: WriteOp) -> BrewResult<()> {
        if self.failed {
            return Err(BrewError::invalid_input("transaction already failed"));
        }
        self.failed = true;
        key.validate()?;
        if self.ops.contains_key(&key) {
            return Err(BrewError::invalid_input("duplicate key"));
        }
        self.ops.insert(key, op);
        self.failed = false;
        Ok(())
    }

    fn commit(self: Box<Self>) -> LedgerFuture<'static, Decision> {
        Box::pin(async move {
            let metrics = self.registration.ledger.metrics.clone();
            metrics
                .commit(async move {
                    if self.failed || self.ops.values().all(|op| matches!(op, WriteOp::Check(_))) {
                        return Err(BrewError::invalid_input("commit requires a valid mutation"));
                    }
                    let reads = self
                        .reads
                        .into_inner()
                        .map_err(|_| BrewError::internal("ledger read set poisoned"))?;
                    // Release our snapshot before COW. The guard must drop before registration.
                    drop(self.view);
                    let mut state = self.registration.ledger.lock()?;
                    state.publish(
                        self.attempt,
                        self.registration.at,
                        Intent {
                            reads,
                            ops: self.ops,
                        },
                    )
                })
                .await
        })
    }
    fn rollback(self: Box<Self>) -> LedgerFuture<'static, ()> {
        Box::pin(async move {
            let metrics = self.registration.ledger.metrics.clone();
            metrics
                .observe(Operation::Rollback, async move {
                    drop(self);
                    Ok(())
                })
                .await
        })
    }
}

impl LedgerRead for MemoryLedger {
    fn get<'a>(&'a self, key: &'a Key) -> LedgerFuture<'a, Option<Record>> {
        Box::pin(self.metrics.observe(Operation::Get, async move {
            key.validate()?;
            let state = self.lock()?;
            Ok(state.current.records.get(key).map(|v| (**v).clone()))
        }))
    }
    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult> {
        Box::pin(self.metrics.observe(Operation::Scan, async move {
            options.validate()?;
            if options.after.is_some() {
                return Err(BrewError::invalid_input("resume on a snapshot"));
            }
            let state = self.lock()?;
            Ok(state.current.scan(options, &BTreeMap::new()))
        }))
    }
}

impl Ledger for MemoryLedger {
    fn revision(&self) -> LedgerFuture<'_, Option<Revision>> {
        Box::pin(self.metrics.observe(
            Operation::Revision,
            async move { Ok(self.lock()?.current.at) },
        ))
    }
    fn snapshot(&self) -> LedgerFuture<'_, Box<dyn LedgerRead>> {
        Box::pin(self.metrics.observe(Operation::Snapshot, async move {
            Ok(Box::new(ReadView {
                view: self.lock()?.current.clone(),
                metrics: self.metrics.clone(),
                _active: self.metrics.active(false),
            }) as Box<dyn LedgerRead>)
        }))
    }
    fn begin(&self, attempt: AttemptId) -> LedgerFuture<'_, Box<dyn LedgerTransaction>> {
        Box::pin(self.metrics.observe(Operation::Begin, async move {
            if attempt.is_nil() {
                return Err(BrewError::invalid_input("nil attempt"));
            }
            let mut state = self.lock()?;
            let view = state.current.clone();
            *state.active.entry(view.at).or_default() += 1;
            Ok(Box::new(Transaction {
                registration: Registration {
                    ledger: MemoryLedger {
                        state: self.state.clone(),
                        metrics: self.metrics.clone(),
                    },
                    _active: self.metrics.active(true),
                    at: view.at,
                },
                view,
                attempt,
                reads: Mutex::default(),
                ops: BTreeMap::new(),
                failed: false,
            }) as Box<dyn LedgerTransaction>)
        }))
    }
    fn decision(&self, id: AttemptId) -> LedgerFuture<'_, Option<Decision>> {
        Box::pin(self.metrics.observe(Operation::Decision, async move {
            Ok(self.lock()?.attempts.get(&id).map(|(_, d)| *d))
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Namespace;
    use std::task::{Context, Poll, Waker};

    fn ready<T>(mut f: LedgerFuture<'_, T>) -> T {
        let Poll::Ready(v) = f.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
            panic!("unexpected suspension");
        };
        v.unwrap()
    }

    #[test]
    fn only_live_views_pin_indexes_and_only_transactions_pin_deletions() {
        let db = MemoryLedger::new();
        let key = Key {
            namespace: Namespace::System,
            key: vec![1],
        };
        let begin = |n| ready(db.begin(AttemptId::from_u128(n)));
        let index = || Arc::as_ptr(&db.lock().unwrap().current.records);
        let initial = index();
        let mut put = begin(1);
        put.apply(
            key.clone(),
            WriteOp::Put {
                expected: None,
                value: vec![2],
            },
        )
        .unwrap();
        let Decision::Committed(rev) = ready(put.commit()) else {
            panic!()
        };
        assert_eq!(index(), initial);
        let view = ready(db.snapshot());
        let first = begin(2);
        let mut second = begin(3);
        let mut delete = begin(4);
        delete.apply(key.clone(), WriteOp::Delete(rev)).unwrap();
        ready(delete.commit());
        assert_ne!(index(), initial);
        drop(first);
        assert!(db.lock().unwrap().deleted.contains_key(&key));
        assert_eq!(ready(second.get(&key)).unwrap().revision, Some(rev));
        second.apply(key.clone(), WriteOp::Delete(rev)).unwrap();
        drop(second.commit());
        assert!(db.lock().unwrap().deleted.is_empty());
        assert!(db.lock().unwrap().active.is_empty());
        assert!(ready(view.get(&key)).is_some());
    }
}

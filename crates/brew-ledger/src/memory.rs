use crate::{
    Decision, Key, Ledger, LedgerFuture, LedgerRead, LedgerTransaction, Record, RecordId, Revision,
    ScanOptions, ScanResult, WriteOp,
};
use brew_common::{AttemptId, BrewError, BrewResult};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    num::NonZeroU64,
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Arc, Mutex, MutexGuard},
};

/// Volatile metadata store. Each instance starts empty and is independent.
/// All historical values, retired identities, transaction intents (including payloads)
/// and decisions remain resident until drop. Memory grows with total writes,
/// including conflicts. History and transaction intents retain separate copies of values.
/// Snapshots and transactions retain this state until the last handle drops. There is no restart recovery.
#[derive(Default)]
pub struct MemoryLedger(Arc<Mutex<State>>);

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

    fn lock(&self) -> BrewResult<MutexGuard<'_, State>> {
        self.0
            .lock()
            .map_err(|_| BrewError::internal("memory ledger lock poisoned"))
    }
}

#[derive(Default)]
struct State {
    attempts: HashMap<AttemptId, (Intent, Decision)>,
    history: BTreeMap<Key, Vec<(Revision, Option<Record>)>>,
    used: HashSet<RecordId>,
    revision: u64,
}

impl State {
    fn revision(&self) -> Option<Revision> {
        NonZeroU64::new(self.revision).map(Revision)
    }

    fn resolve(&self, at: Option<Revision>) -> BrewResult<Option<Revision>> {
        if at > self.revision() {
            return Err(BrewError::invalid_input("future revision"));
        }
        Ok(at.or_else(|| self.revision()))
    }

    fn at(&self, key: &Key, at: Option<Revision>) -> Option<&Record> {
        let at = at?;
        let entries = self.history.get(key)?;
        let end = entries.partition_point(|e| e.0 <= at);
        entries[..end].last()?.1.as_ref()
    }

    fn evaluate(&self, at: Option<Revision>, intent: &Intent) -> BrewResult<Decision> {
        let changed = |entries: &Vec<(Revision, Option<Record>)>| {
            entries.last().is_some_and(|e| Some(e.0) > at)
        };
        for key in intent.reads.keys.iter().chain(intent.ops.keys()) {
            if self.history.get(key).is_some_and(changed) {
                return Ok(Decision::Conflict);
            }
        }
        for prefix in &intent.reads.prefixes {
            if self
                .history
                .range(prefix..)
                .take_while(|(k, _)| {
                    k.namespace == prefix.namespace && k.key.starts_with(&prefix.key)
                })
                .any(|(_, v)| changed(v))
            {
                return Ok(Decision::Conflict);
            }
        }
        for (key, op) in &intent.ops {
            if self.at(key, at).and_then(Record::version) != op.expected()
                || matches!(op,WriteOp::Create{id,..} if self.used.contains(id))
            {
                return Ok(Decision::Conflict);
            }
        }
        let next = self
            .revision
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
    ) -> BrewResult<Decision> {
        if let Some((original, decision)) = self.attempts.get(&attempt) {
            if original != &intent {
                return Err(BrewError::invalid_input("attempt intent mismatch"));
            }
            return Ok(*decision);
        }
        let outcome = self.evaluate(at, &intent)?;
        if let Decision::Committed(revision) = outcome {
            self.revision = revision.0.get();
            for (key, op) in &intent.ops {
                if matches!(op, WriteOp::Check(_)) {
                    continue;
                }
                if let WriteOp::Create { id, .. } = op {
                    self.used.insert(*id);
                }
                self.history
                    .entry(key.clone())
                    .or_default()
                    .push((revision, op.record(Some(revision))));
            }
        }
        self.attempts.insert(attempt, (intent, outcome));
        Ok(outcome)
    }

    fn read(
        &self,
        key: &Key,
        at: Option<Revision>,
        ops: &BTreeMap<Key, WriteOp>,
    ) -> Option<Record> {
        match ops.get(key) {
            None | Some(WriteOp::Check(_)) => self.at(key, at).cloned(),
            Some(op) => op.record(None),
        }
    }

    fn scan(
        &self,
        options: &ScanOptions,
        at: Option<Revision>,
        ops: &BTreeMap<Key, WriteOp>,
    ) -> ScanResult {
        let mut page = ScanResult {
            revision: at,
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
            .history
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
            let Some(record) = self.read(key, at, ops) else {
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

impl WriteOp {
    fn record(&self, revision: Option<Revision>) -> Option<Record> {
        let (id, value) = match self {
            Self::Create { id, value } => (*id, value),
            Self::Replace { expected, value } => (expected.id, value),
            Self::Delete(_) | Self::Check(_) => return None,
        };
        Some(Record {
            id,
            revision,
            value: value.clone(),
        })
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

struct Snapshot {
    ledger: MemoryLedger,
    at: Option<Revision>,
}

struct Transaction {
    view: Snapshot,
    attempt: AttemptId,
    reads: Mutex<Reads>,
    ops: BTreeMap<Key, WriteOp>,
    created: HashSet<RecordId>,
    failed: bool,
}

impl LedgerRead for Snapshot {
    fn get<'a>(&'a self, key: &'a Key) -> LedgerFuture<'a, Option<Record>> {
        Box::pin(async move {
            key.validate()?;
            Ok(self.ledger.lock()?.at(key, self.at).cloned())
        })
    }
    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult> {
        Box::pin(async move {
            options.validate()?;
            Ok(self.ledger.lock()?.scan(options, self.at, &BTreeMap::new()))
        })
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
        Box::pin(async move {
            key.validate()?;
            self.reads()?.keys.insert(key.clone());
            Ok(self.view.ledger.lock()?.read(key, self.view.at, &self.ops))
        })
    }

    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult> {
        Box::pin(async move {
            options.validate()?;
            self.reads()?.prefixes.insert(Key {
                namespace: options.namespace,
                key: options.prefix.clone(),
            });
            Ok(self
                .view
                .ledger
                .lock()?
                .scan(options, self.view.at, &self.ops))
        })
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
        if self.ops.contains_key(&key) || op.expected().is_some_and(|v| v.id.is_nil()) {
            return Err(BrewError::invalid_input(
                "duplicate key or invalid expected identity",
            ));
        }
        if let WriteOp::Create { id, .. } = &op
            && (id.is_nil() || !self.created.insert(*id))
        {
            return Err(BrewError::invalid_input(
                "invalid or duplicate creation identity",
            ));
        }
        self.ops.insert(key, op);
        self.failed = false;
        Ok(())
    }

    fn commit(self: Box<Self>) -> LedgerFuture<'static, Decision> {
        Box::pin(async move {
            if self.failed || self.ops.values().all(|op| matches!(op, WriteOp::Check(_))) {
                return Err(BrewError::invalid_input("commit requires a valid mutation"));
            }
            let reads = self
                .reads
                .into_inner()
                .map_err(|_| BrewError::internal("ledger read set poisoned"))?;
            self.view.ledger.lock()?.publish(
                self.attempt,
                self.view.at,
                Intent {
                    reads,
                    ops: self.ops,
                },
            )
        })
    }
    fn rollback(self: Box<Self>) -> LedgerFuture<'static, ()> {
        Box::pin(async move {
            drop(self);
            Ok(())
        })
    }
}

impl LedgerRead for MemoryLedger {
    fn get<'a>(&'a self, key: &'a Key) -> LedgerFuture<'a, Option<Record>> {
        Box::pin(async move {
            key.validate()?;
            let state = self.lock()?;
            Ok(state.at(key, state.revision()).cloned())
        })
    }
    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult> {
        Box::pin(async move {
            options.validate()?;
            if options.after.is_some() {
                return Err(BrewError::invalid_input("resume on a snapshot"));
            }
            let state = self.lock()?;
            Ok(state.scan(options, state.revision(), &BTreeMap::new()))
        })
    }
}

impl MemoryLedger {
    fn view(&self, at: Option<Revision>) -> BrewResult<Snapshot> {
        Ok(Snapshot {
            ledger: MemoryLedger(self.0.clone()),
            at: self.lock()?.resolve(at)?,
        })
    }
}

impl Ledger for MemoryLedger {
    fn revision(&self) -> LedgerFuture<'_, Option<Revision>> {
        Box::pin(async move { Ok(self.lock()?.revision()) })
    }
    fn snapshot(&self, at: Option<Revision>) -> LedgerFuture<'_, Box<dyn LedgerRead>> {
        Box::pin(async move { Ok(Box::new(self.view(at)?) as Box<dyn LedgerRead>) })
    }
    fn begin(&self, attempt: AttemptId) -> LedgerFuture<'_, Box<dyn LedgerTransaction>> {
        Box::pin(async move {
            if attempt.is_nil() {
                return Err(BrewError::invalid_input("nil attempt"));
            }
            Ok(Box::new(Transaction {
                view: self.view(None)?,
                attempt,
                reads: Mutex::default(),
                ops: BTreeMap::new(),
                created: HashSet::new(),
                failed: false,
            }) as Box<dyn LedgerTransaction>)
        })
    }
    fn decision(&self, id: AttemptId) -> LedgerFuture<'_, Option<Decision>> {
        Box::pin(async move { Ok(self.lock()?.attempts.get(&id).map(|(_, d)| *d)) })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::Namespace;
    use std::task::{Context, Poll, Waker};

    #[test]
    fn retained_gap_uses_the_previous_publication() {
        let ledger = MemoryLedger::new();
        let key = Key {
            namespace: Namespace::System,
            key: vec![1],
        };
        let rev = |n| Revision(NonZeroU64::new(n).unwrap());
        let version = crate::Version {
            id: RecordId::from_u128(1),
            revision: rev(1),
        };
        let record = Record {
            id: version.id,
            revision: Some(version.revision),
            value: vec![1],
        };
        // Simulate a backend that skips revision 2 and deletes the key at 3.
        {
            let mut state = ledger.lock().unwrap();
            state.revision = 3;
            state.history.insert(
                key.clone(),
                vec![(rev(1), Some(record.clone())), (rev(3), None)],
            );
        }
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(Ok(snapshot)) = ledger.snapshot(Some(rev(2))).as_mut().poll(&mut cx) else {
            panic!()
        };
        let Poll::Ready(Ok(found)) = snapshot.get(&key).as_mut().poll(&mut cx) else {
            panic!()
        };
        assert_eq!(found, Some(record.clone()));
        let options = ScanOptions {
            namespace: Namespace::System,
            prefix: vec![],
            after: None,
            limit: 1,
        };
        let Poll::Ready(Ok(page)) = snapshot.scan(&options).as_mut().poll(&mut cx) else {
            panic!()
        };
        assert_eq!(page.revision, Some(rev(2)));
        assert_eq!(page.entries, vec![(key, record)]);
    }
}

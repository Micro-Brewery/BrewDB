use crate::{
    Decision, Key, Ledger, LedgerFuture, Record, RecordId, Revision, ScanOptions, ScanResult,
    Version, WriteBatch, WriteOp,
};
use brew_common::{AttemptId, BrewError, BrewResult};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    num::NonZeroU64,
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Mutex, MutexGuard},
};

/// Volatile metadata store. Each instance starts empty and is independent.
/// All historical values, retired identities, batches (including payloads)
/// and decisions remain resident until drop. Memory grows with total writes,
/// including conflicts. History and batches retain separate copies of values.
/// No history is reclaimed before drop. There is no restart recovery.
#[derive(Default)]
pub struct MemoryLedger(Mutex<State>);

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
    attempts: HashMap<AttemptId, (WriteBatch, Decision)>,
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
        Self::visible(self.history.get(key)?, at)
    }

    fn visible(entries: &[(Revision, Option<Record>)], at: Option<Revision>) -> Option<&Record> {
        let end = at.map_or(entries.len(), |r| entries.partition_point(|e| e.0 <= r));
        entries[..end].last()?.1.as_ref()
    }

    fn evaluate(&self, batch: &WriteBatch) -> BrewResult<Decision> {
        for (key, op) in batch.ops() {
            if self.at(key, None).map(|r| r.version) != op.expected()
                || matches!(op, WriteOp::Create { id, .. } if self.used.contains(id))
            {
                return Ok(Decision::Conflict);
            }
        }
        let n = self
            .revision
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or_else(|| BrewError::invalid_input("revision exhausted"))?;
        Ok(Decision::Committed(Revision(n)))
    }

    fn apply(&mut self, batch: WriteBatch, outcome: Decision) {
        if let Decision::Committed(revision) = outcome {
            self.revision = revision.0.get();
            for (key, op) in batch.ops() {
                let record = match op {
                    WriteOp::Check(_) => continue,
                    WriteOp::Create { id, value } => {
                        self.used.insert(*id);
                        Some(Record {
                            version: Version { id: *id, revision },
                            value: value.clone(),
                        })
                    }
                    WriteOp::Replace { expected, value } => Some(Record {
                        version: Version {
                            id: expected.id,
                            revision,
                        },
                        value: value.clone(),
                    }),
                    WriteOp::Delete(_) => None,
                };
                self.history
                    .entry(key.clone())
                    .or_default()
                    .push((revision, record));
            }
        }
        self.attempts.insert(batch.attempt(), (batch, outcome));
    }
}

impl Ledger for MemoryLedger {
    fn revision(&self) -> LedgerFuture<'_, Option<Revision>> {
        Box::pin(async move { Ok(self.lock()?.revision()) })
    }

    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult> {
        Box::pin(async move {
            options.validate()?;
            let state = self.lock()?;
            let revision = state.resolve(options.at)?;
            let mut page = ScanResult {
                revision,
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
            for (key, history) in state.history.range((start, Unbounded)) {
                if key.namespace != options.namespace || !key.key.starts_with(&options.prefix) {
                    break;
                }
                let Some(record) = State::visible(history, revision) else {
                    continue;
                };
                if page.entries.len() == options.limit {
                    page.next_after = page.entries.last().map(|(k, _)| k.key.clone());
                    break;
                }
                page.entries.push((key.clone(), record.clone()));
            }
            Ok(page)
        })
    }

    fn write<'a>(&'a self, batch: &'a WriteBatch) -> LedgerFuture<'a, Decision> {
        Box::pin(async move {
            let mut state = self.lock()?;
            if let Some((original, decision)) = state.attempts.get(&batch.attempt()) {
                if original != batch {
                    return Err(BrewError::invalid_input("attempt payload mismatch"));
                }
                return Ok(*decision);
            }
            let decision = state.evaluate(batch)?;
            state.apply(batch.clone(), decision);
            Ok(decision)
        })
    }

    fn decision(&self, id: AttemptId) -> LedgerFuture<'_, Option<Decision>> {
        Box::pin(async move { Ok(self.lock()?.attempts.get(&id).map(|(_, d)| *d)) })
    }

    fn get<'a>(&'a self, key: &'a Key, at: Option<Revision>) -> LedgerFuture<'a, Option<Record>> {
        Box::pin(async move {
            key.validate()?;
            let state = self.lock()?;
            Ok(state.at(key, state.resolve(at)?).cloned())
        })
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
        let version = Version {
            id: RecordId::from_u128(1),
            revision: rev(1),
        };
        let record = Record {
            version,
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
        let Poll::Ready(Ok(found)) = ledger.get(&key, Some(rev(2))).as_mut().poll(&mut cx) else {
            panic!()
        };
        assert_eq!(found, Some(record.clone()));
        let options = ScanOptions {
            namespace: Namespace::System,
            prefix: vec![],
            after: None,
            at: Some(rev(2)),
            limit: 1,
        };
        let Poll::Ready(Ok(page)) = ledger.scan(&options).as_mut().poll(&mut cx) else {
            panic!()
        };
        assert_eq!(page.revision, Some(rev(2)));
        assert_eq!(page.entries, vec![(key, record)]);
    }
}

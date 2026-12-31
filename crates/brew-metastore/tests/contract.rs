//! Test-only reference for transaction semantics within one process lifetime.
//! Durability and recovery require a concrete backend.
use brew_common::{AttemptId, BrewError, BrewResult, DatabaseId};
use brew_metastore::{
    Change, CommitBatch, Decision, Key, Metastore, Namespace, Record, RecordId, Revision,
    ScanOptions, ScanResult, Version,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    num::NonZeroU64,
    sync::Mutex,
};

#[derive(Default)]
struct MemoryMetastore(Mutex<State>);

#[derive(Default)]
struct State {
    attempts: HashMap<AttemptId, (CommitBatch, Decision)>,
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
        let entries = self.history.get(key)?;
        let end = at.map_or(entries.len(), |r| entries.partition_point(|e| e.0 <= r));
        entries[..end].last()?.1.as_ref()
    }
    fn evaluate(&self, batch: &CommitBatch) -> BrewResult<Decision> {
        for (key, op) in batch.changes() {
            if self.at(key, None).map(|r| r.version) != op.expected()
                || matches!(op, Change::Create { id, .. } if self.used.contains(id))
            {
                return Ok(Decision::Conflict);
            }
        }
        let n = self
            .revision
            .checked_add(1)
            .ok_or_else(|| BrewError::invalid_input("revision exhausted"))?;
        Ok(Decision::Committed(Revision(NonZeroU64::new(n).unwrap())))
    }
    fn apply(&mut self, batch: CommitBatch, outcome: Decision) {
        if let Decision::Committed(revision) = outcome {
            self.revision = revision.0.get();
            for (key, op) in batch.changes() {
                let record = match op {
                    Change::Check(_) => continue,
                    Change::Create { id, value } => {
                        self.used.insert(*id);
                        Some(Record {
                            version: Version { id: *id, revision },
                            value: value.clone(),
                        })
                    }
                    Change::Replace { expected, value } => Some(Record {
                        version: Version {
                            id: expected.id,
                            revision,
                        },
                        value: value.clone(),
                    }),
                    Change::Delete(_) => None,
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

impl Metastore for MemoryMetastore {
    fn revision(&self) -> BrewResult<Option<Revision>> {
        Ok(self.0.lock().unwrap().revision())
    }
    fn scan(&self, options: &ScanOptions) -> BrewResult<ScanResult> {
        options.validate()?;
        let state = self.0.lock().unwrap();
        let revision = state.resolve(options.at)?;
        let mut page = ScanResult {
            revision,
            entries: Vec::new(),
            next_after: None,
        };
        for key in state.history.keys() {
            if key.namespace != options.namespace
                || !key.key.starts_with(&options.prefix)
                || options
                    .after
                    .as_ref()
                    .is_some_and(|after| key.key <= *after)
            {
                continue;
            }
            let Some(record) = state.at(key, revision) else {
                continue;
            };
            if page.entries.len() == options.limit {
                page.next_after = page.entries.last().map(|(k, _)| k.key.clone());
                break;
            }
            page.entries.push((key.clone(), record.clone()));
        }
        Ok(page)
    }
    fn commit(&self, batch: &CommitBatch) -> BrewResult<Decision> {
        let mut state = self.0.lock().unwrap();
        if let Some((original, decision)) = state.attempts.get(&batch.attempt()) {
            if original != batch {
                return Err(BrewError::invalid_input("attempt payload mismatch"));
            }
            return Ok(*decision);
        }
        let decision = state.evaluate(batch)?;
        state.apply(batch.clone(), decision);
        Ok(decision)
    }
    fn decision(&self, id: AttemptId) -> BrewResult<Option<Decision>> {
        Ok(self.0.lock().unwrap().attempts.get(&id).map(|(_, d)| *d))
    }
    fn read(&self, key: &Key, at: Option<Revision>) -> BrewResult<Option<Record>> {
        key.validate()?;
        let state = self.0.lock().unwrap();
        Ok(state.at(key, state.resolve(at)?).cloned())
    }
}

fn batch(id: u128, ops: Vec<(Key, Change)>) -> CommitBatch {
    CommitBatch::new(AttemptId::from_u128(id), ops).unwrap()
}
fn create(id: u128) -> Change {
    Change::Create {
        id: RecordId::from_u128(id),
        value: vec![1; 256],
    }
}
fn version(id: u128, r: u64) -> Version {
    Version {
        id: RecordId::from_u128(id),
        revision: Revision(NonZeroU64::new(r).unwrap()),
    }
}
fn replace(expected: Version, v: u8) -> Change {
    Change::Replace {
        expected,
        value: vec![v; 256],
    }
}
fn key(namespace: Namespace, bytes: &[u8]) -> Key {
    Key {
        namespace,
        key: bytes.to_vec(),
    }
}
fn catalog() -> Key {
    key(Namespace::System, b"catalog/warehouse")
}
fn managed() -> Key {
    key(Namespace::Database(DatabaseId::from_u128(1)), b"orders")
}
fn seed() -> CommitBatch {
    batch(1, vec![(catalog(), create(1)), (managed(), create(2))])
}
fn update() -> CommitBatch {
    batch(
        2,
        vec![
            (catalog(), replace(version(1, 1), 2)),
            (managed(), replace(version(2, 1), 3)),
        ],
    )
}

#[test]
fn canonical_batches_reject_ambiguous_writes() {
    let valid = AttemptId::new_v7();
    for ops in [
        vec![],
        vec![(catalog(), Change::Check(None))],
        vec![(catalog(), create(1)), (catalog(), create(2))],
        vec![(catalog(), create(1)), (managed(), create(1))],
        vec![(managed(), create(0))],
    ] {
        assert!(CommitBatch::new(valid, ops).is_err());
    }
    assert!(CommitBatch::new(AttemptId::nil(), seed().changes().to_vec()).is_err());
    assert_eq!(
        seed(),
        batch(1, seed().changes().iter().cloned().rev().collect())
    );
}

fn record(id: u128, revision: u64, byte: u8) -> Option<Record> {
    Some(Record {
        version: version(id, revision),
        value: vec![byte; 256],
    })
}

#[test]
fn batches_publish_both_values_or_neither() {
    let db = MemoryMetastore::default();
    assert_eq!(db.decision(seed().attempt()).unwrap(), None);
    let first = db.commit(&seed()).unwrap();
    assert_eq!(first, Decision::Committed(version(1, 1).revision));
    let stale = batch(
        3,
        vec![
            (catalog(), replace(version(1, 1), 9)),
            (managed(), Change::Check(Some(version(2, 2)))),
        ],
    );
    assert_eq!(db.commit(&stale).unwrap(), Decision::Conflict);
    assert_eq!(db.read(&catalog(), None).unwrap(), record(1, 1, 1));
    assert_eq!(db.read(&managed(), None).unwrap(), record(2, 1, 1));
    let second = db.commit(&update()).unwrap();
    assert_eq!(second, Decision::Committed(version(1, 2).revision));
    assert_eq!(db.commit(&seed()).unwrap(), first);
    assert_eq!(db.commit(&update()).unwrap(), second);
    let changed = batch(
        2,
        vec![
            (catalog(), replace(version(1, 1), 8)),
            (managed(), replace(version(2, 1), 3)),
        ],
    );
    assert!(db.commit(&changed).is_err());
    for (key, id, byte) in [(catalog(), 1, 2), (managed(), 2, 3)] {
        assert_eq!(db.read(&key, None).unwrap(), record(id, 2, byte));
        assert_eq!(
            db.read(&key, Some(version(id, 1).revision)).unwrap(),
            record(id, 1, 1)
        );
    }
}

#[test]
fn recreation_preserves_history_and_retires_identity() {
    let db = MemoryMetastore::default();
    db.commit(&seed()).unwrap();
    db.commit(&update()).unwrap();
    assert_eq!(
        db.commit(&batch(4, vec![(catalog(), Change::Delete(version(1, 2)))]))
            .unwrap(),
        Decision::Committed(version(1, 3).revision)
    );
    assert_eq!(
        db.commit(&batch(5, vec![(catalog(), create(1))])).unwrap(),
        Decision::Conflict
    );
    assert_eq!(db.read(&catalog(), None).unwrap(), None);
    assert_eq!(
        db.commit(&batch(6, vec![(catalog(), create(3))])).unwrap(),
        Decision::Committed(version(3, 4).revision)
    );
    assert_eq!(db.read(&catalog(), None).unwrap(), record(3, 4, 1));
    assert_eq!(
        db.read(&catalog(), Some(version(1, 2).revision)).unwrap(),
        record(1, 2, 2)
    );
    assert_eq!(
        db.read(&catalog(), Some(version(1, 3).revision)).unwrap(),
        None
    );
    assert!(db.read(&catalog(), Some(version(3, 5).revision)).is_err());
}

#[test]
fn rejected_attempt_stays_rejected_when_precondition_becomes_true() {
    let db = MemoryMetastore::default();
    let ops = vec![
        (catalog(), Change::Check(Some(version(1, 1)))),
        (key(Namespace::System, b"mount/db"), create(3)),
    ];
    let before = batch(3, ops.clone());
    assert_eq!(db.commit(&before).unwrap(), Decision::Conflict);
    db.commit(&seed()).unwrap();

    assert_eq!(db.commit(&before).unwrap(), Decision::Conflict);
    assert_eq!(
        db.read(&key(Namespace::System, b"mount/db"), None).unwrap(),
        None
    );
    assert_eq!(
        db.commit(&batch(4, ops)).unwrap(),
        Decision::Committed(version(3, 2).revision)
    );
    assert_eq!(
        db.read(&catalog(), None).unwrap().unwrap().version,
        version(1, 1)
    );
}

#[test]
fn one_winner_per_version() {
    let db = MemoryMetastore::default();
    db.commit(&seed()).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let run = |id| {
        let candidate = batch(id, vec![(managed(), replace(version(2, 1), id as u8))]);
        barrier.wait();
        db.commit(&candidate).unwrap()
    };
    let results = std::thread::scope(|s| {
        let other = s.spawn(|| run(3));
        [run(2), other.join().unwrap()]
    });
    assert_eq!(
        results.iter().filter(|d| **d == Decision::Conflict).count(),
        1
    );

    for (id, d) in (2..=3).zip(results) {
        if let Decision::Committed(revision) = d {
            assert_eq!(revision, version(2, 2).revision);
            assert_eq!(db.read(&managed(), None).unwrap(), record(2, 2, id as u8));
        }
        assert_eq!(db.decision(AttemptId::from_u128(id)).unwrap(), Some(d));
    }
}

fn scan(namespace: Namespace) -> ScanOptions {
    ScanOptions {
        namespace,
        prefix: vec![],
        at: None,
        after: None,
        limit: usize::MAX,
    }
}

#[test]
fn empty_store_and_invalid_inputs() {
    let db = MemoryMetastore::default();
    let all = scan(Namespace::System);
    let future = Some(version(1, 1).revision);
    assert_eq!(db.revision().unwrap(), None);
    assert_eq!(
        db.scan(&all).unwrap(),
        ScanResult {
            revision: None,
            entries: vec![],
            next_after: None
        }
    );
    assert!(db.read(&catalog(), future).is_err());
    let nil = Namespace::Database(DatabaseId::nil());
    for k in [
        key(nil, b"x"),
        key(Namespace::System, b""),
        key(Namespace::Database(DatabaseId::from_u128(1)), b""),
    ] {
        assert!(db.read(&k, None).is_err());
        assert!(CommitBatch::new(AttemptId::new_v7(), vec![(k, create(1))]).is_err());
    }
    assert!(
        db.scan(&ScanOptions {
            at: future,
            ..all.clone()
        })
        .is_err()
    );
    db.commit(&seed()).unwrap();
    for options in [
        scan(nil),
        ScanOptions {
            limit: 0,
            ..all.clone()
        },
        ScanOptions {
            after: Some(vec![1]),
            ..all.clone()
        },
        ScanOptions {
            after: Some(vec![]),
            at: future,
            ..all.clone()
        },
        ScanOptions {
            after: Some(vec![1]),
            at: future,
            prefix: vec![2],
            ..all
        },
    ] {
        assert!(db.scan(&options).is_err());
    }
}

#[test]
fn identical_bytes_are_isolated_by_namespace() {
    let db = MemoryMetastore::default();
    let scopes = [
        Namespace::System,
        Namespace::Database(DatabaseId::from_u128(1)),
        Namespace::Database(DatabaseId::from_u128(2)),
    ];
    let ops = scopes
        .iter()
        .enumerate()
        .map(|(i, ns)| (key(*ns, &[255]), create(i as u128 + 1)))
        .collect();
    db.commit(&batch(1, ops)).unwrap();
    for (i, ns) in scopes.into_iter().enumerate() {
        let k = key(ns, &[255]);
        let expected = record(i as u128 + 1, 1, 1).unwrap();
        assert_eq!(db.read(&k, None).unwrap(), Some(expected.clone()));
        let page = db.scan(&scan(ns)).unwrap();
        assert_eq!(page.entries, vec![(k, expected)]);
        assert_eq!(page.next_after, None);
    }
}

#[test]
fn prefix_pages_keep_the_first_revision_across_writes() {
    let db = MemoryMetastore::default();
    let system = Namespace::System;
    let a = key(system, &[255]);
    let b = key(system, &[255, 0]);
    let c = key(system, &[255, 255]);
    db.commit(&batch(
        1,
        vec![
            (c.clone(), create(3)),
            (a.clone(), create(1)),
            (b.clone(), create(2)),
            (key(system, &[254]), create(4)),
        ],
    ))
    .unwrap();
    let mut options = ScanOptions {
        prefix: vec![255],
        limit: 1,
        ..scan(system)
    };
    let page = db.scan(&options).unwrap();
    assert_eq!(page.entries, vec![(a.clone(), record(1, 1, 1).unwrap())]);
    assert_eq!(page.revision, Some(version(1, 1).revision));
    assert_eq!(page.next_after, Some(a.key.clone()));
    options.after = page.next_after;
    options.at = page.revision;
    options.limit = 2;
    let added = key(system, &[255, 1]);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            db.commit(&batch(
                2,
                vec![
                    (a.clone(), Change::Delete(version(1, 1))),
                    (b.clone(), Change::Delete(version(2, 1))),
                    (c.clone(), replace(version(3, 1), 9)),
                    (added.clone(), create(5)),
                ],
            ))
            .unwrap()
        });
    });
    assert_eq!(db.revision().unwrap(), Some(version(1, 2).revision));
    let second = db.scan(&options).unwrap();
    assert_eq!(second.revision, options.at);
    assert_eq!(
        second.entries,
        vec![
            (b, record(2, 1, 1).unwrap()),
            (c.clone(), record(3, 1, 1).unwrap())
        ]
    );
    assert_eq!(second.next_after, None);
    let latest = db
        .scan(&ScanOptions {
            at: None,
            after: None,
            ..options
        })
        .unwrap();
    assert_eq!(
        latest.entries,
        vec![
            (added, record(5, 2, 1).unwrap()),
            (c, record(3, 2, 9).unwrap())
        ]
    );
    assert_eq!(latest.next_after, None);
}

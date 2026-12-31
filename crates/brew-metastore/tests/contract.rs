//! Test-only reference for transaction semantics within one process lifetime.
//! Durability and recovery require a concrete backend.
use brew_common::{AttemptId, BrewError, BrewResult, DatabaseId};
use brew_metastore::{
    Change, CommitRequest, Decision, Key, Metastore, Record, RecordId, Revision, Version,
};
use std::{
    collections::{HashMap, HashSet},
    num::NonZeroU64,
    sync::Mutex,
};

#[derive(Default)]
struct MemoryMetastore(Mutex<State>);

#[derive(Default)]
struct State {
    attempts: HashMap<AttemptId, (CommitRequest, Decision)>,
    history: HashMap<Key, Vec<(Revision, Option<Record>)>>,
    used: HashSet<RecordId>,
    revision: u64,
}
impl State {
    fn at(&self, key: &Key, at: Option<Revision>) -> Option<&Record> {
        let entries = self.history.get(key)?;
        let end = at.map_or(entries.len(), |r| entries.partition_point(|e| e.0 <= r));
        entries[..end].last()?.1.as_ref()
    }
    fn evaluate(&self, req: &CommitRequest) -> BrewResult<Decision> {
        for (key, op) in req.changes() {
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
    fn apply(&mut self, req: CommitRequest, outcome: Decision) {
        if let Decision::Committed(revision) = outcome {
            self.revision = revision.0.get();
            for (key, op) in req.changes() {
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
        self.attempts.insert(req.attempt(), (req, outcome));
    }
}

impl Metastore for MemoryMetastore {
    fn commit(&self, req: &CommitRequest) -> BrewResult<Decision> {
        let mut state = self.0.lock().unwrap();
        if let Some((original, decision)) = state.attempts.get(&req.attempt()) {
            if original != req {
                return Err(BrewError::invalid_input("attempt payload mismatch"));
            }
            return Ok(*decision);
        }
        let decision = state.evaluate(req)?;
        state.apply(req.clone(), decision);
        Ok(decision)
    }
    fn decision(&self, id: AttemptId) -> BrewResult<Option<Decision>> {
        Ok(self.0.lock().unwrap().attempts.get(&id).map(|(_, d)| *d))
    }
    fn read(&self, key: &Key, at: Option<Revision>) -> BrewResult<Option<Record>> {
        let state = self.0.lock().unwrap();
        if at.is_some_and(|r| r.0.get() > state.revision) {
            return Err(BrewError::invalid_input("future revision"));
        }
        Ok(state.at(key, at).cloned())
    }
}

fn request(id: u128, ops: Vec<(Key, Change)>) -> CommitRequest {
    CommitRequest::new(AttemptId::from_u128(id), ops).unwrap()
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
fn catalog() -> Key {
    Key::Catalog("warehouse".into())
}
fn managed() -> Key {
    Key::Managed {
        database: DatabaseId::from_u128(1),
        key: b"orders".to_vec(),
    }
}
fn seed() -> CommitRequest {
    request(1, vec![(catalog(), create(1)), (managed(), create(2))])
}
fn update() -> CommitRequest {
    request(
        2,
        vec![
            (catalog(), replace(version(1, 1), 2)),
            (managed(), replace(version(2, 1), 3)),
        ],
    )
}

#[test]
fn canonical_requests_reject_ambiguous_writes() {
    let valid = AttemptId::new_v7();
    for ops in [
        vec![],
        vec![(catalog(), Change::Check(None))],
        vec![(catalog(), create(1)), (catalog(), create(2))],
        vec![(catalog(), create(1)), (managed(), create(1))],
        vec![(managed(), create(0))],
        vec![(Key::Mount(String::new()), create(1))],
    ] {
        assert!(CommitRequest::new(valid, ops).is_err());
    }
    assert!(CommitRequest::new(AttemptId::nil(), seed().changes().to_vec()).is_err());
    assert_eq!(
        seed(),
        request(1, seed().changes().iter().cloned().rev().collect())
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
    let stale = request(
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
    let changed = request(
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
        db.commit(&request(
            4,
            vec![(catalog(), Change::Delete(version(1, 2)))]
        ))
        .unwrap(),
        Decision::Committed(version(1, 3).revision)
    );
    assert_eq!(
        db.commit(&request(5, vec![(catalog(), create(1))]))
            .unwrap(),
        Decision::Conflict
    );
    assert_eq!(db.read(&catalog(), None).unwrap(), None);
    assert_eq!(
        db.commit(&request(6, vec![(catalog(), create(3))]))
            .unwrap(),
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
        (Key::Mount("db".into()), create(3)),
    ];
    let before = request(3, ops.clone());
    assert_eq!(db.commit(&before).unwrap(), Decision::Conflict);
    db.commit(&seed()).unwrap();

    assert_eq!(db.commit(&before).unwrap(), Decision::Conflict);
    assert_eq!(db.read(&Key::Mount("db".into()), None).unwrap(), None);
    assert_eq!(
        db.commit(&request(4, ops)).unwrap(),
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
        let r = request(id, vec![(managed(), replace(version(2, 1), id as u8))]);
        barrier.wait();
        db.commit(&r).unwrap()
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

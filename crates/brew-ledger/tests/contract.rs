//! Exercise the public Ledger API against independent in-memory instances.
use brew_common::{AttemptId, DatabaseId};
use brew_ledger::{
    Decision, Key, Ledger, MemoryLedger, Namespace, Record, RecordId, Revision, ScanOptions,
    ScanResult, Version, WriteBatch, WriteOp,
};
use std::num::NonZeroU64;

fn batch(id: u128, ops: Vec<(Key, WriteOp)>) -> WriteBatch {
    WriteBatch::new(AttemptId::from_u128(id), ops).unwrap()
}
fn create(id: u128) -> WriteOp {
    WriteOp::Create {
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
fn replace(expected: Version, v: u8) -> WriteOp {
    WriteOp::Replace {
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
fn seed() -> WriteBatch {
    batch(1, vec![(catalog(), create(1)), (managed(), create(2))])
}
fn update() -> WriteBatch {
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
        vec![(catalog(), WriteOp::Check(None))],
        vec![(catalog(), create(1)), (catalog(), create(2))],
        vec![(catalog(), create(1)), (managed(), create(1))],
        vec![(managed(), create(0))],
    ] {
        assert!(WriteBatch::new(valid, ops).is_err());
    }
    assert!(WriteBatch::new(AttemptId::nil(), seed().ops().to_vec()).is_err());
    assert_eq!(
        seed(),
        batch(1, seed().ops().iter().cloned().rev().collect())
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
    let db = MemoryLedger::default();
    assert_eq!(db.decision(seed().attempt()).unwrap(), None);
    let first = db.write(&seed()).unwrap();
    assert_eq!(first, Decision::Committed(version(1, 1).revision));
    let stale = batch(
        3,
        vec![
            (catalog(), replace(version(1, 1), 9)),
            (managed(), WriteOp::Check(Some(version(2, 2)))),
        ],
    );
    assert_eq!(db.write(&stale).unwrap(), Decision::Conflict);
    assert_eq!(db.get(&catalog(), None).unwrap(), record(1, 1, 1));
    assert_eq!(db.get(&managed(), None).unwrap(), record(2, 1, 1));
    let second = db.write(&update()).unwrap();
    assert_eq!(second, Decision::Committed(version(1, 2).revision));
    assert_eq!(db.write(&seed()).unwrap(), first);
    assert_eq!(db.write(&update()).unwrap(), second);
    let changed = batch(
        2,
        vec![
            (catalog(), replace(version(1, 1), 8)),
            (managed(), replace(version(2, 1), 3)),
        ],
    );
    assert!(db.write(&changed).is_err());
    for (key, id, byte) in [(catalog(), 1, 2), (managed(), 2, 3)] {
        assert_eq!(db.get(&key, None).unwrap(), record(id, 2, byte));
        assert_eq!(
            db.get(&key, Some(version(id, 1).revision)).unwrap(),
            record(id, 1, 1)
        );
    }
}

#[test]
fn recreation_preserves_history_and_retires_identity() {
    let db = MemoryLedger::default();
    db.write(&seed()).unwrap();
    db.write(&update()).unwrap();
    assert_eq!(
        db.write(&batch(4, vec![(catalog(), WriteOp::Delete(version(1, 2)))]))
            .unwrap(),
        Decision::Committed(version(1, 3).revision)
    );
    assert_eq!(
        db.write(&batch(5, vec![(catalog(), create(1))])).unwrap(),
        Decision::Conflict
    );
    assert_eq!(db.get(&catalog(), None).unwrap(), None);
    assert_eq!(
        db.write(&batch(6, vec![(catalog(), create(3))])).unwrap(),
        Decision::Committed(version(3, 4).revision)
    );
    assert_eq!(db.get(&catalog(), None).unwrap(), record(3, 4, 1));
    assert_eq!(
        db.get(&catalog(), Some(version(1, 2).revision)).unwrap(),
        record(1, 2, 2)
    );
    assert_eq!(
        db.get(&catalog(), Some(version(1, 3).revision)).unwrap(),
        None
    );
    assert!(db.get(&catalog(), Some(version(3, 5).revision)).is_err());
}

#[test]
fn rejected_attempt_stays_rejected_when_precondition_becomes_true() {
    let db = MemoryLedger::default();
    let ops = vec![
        (catalog(), WriteOp::Check(Some(version(1, 1)))),
        (key(Namespace::System, b"mount/db"), create(3)),
    ];
    let before = batch(3, ops.clone());
    assert_eq!(db.write(&before).unwrap(), Decision::Conflict);
    db.write(&seed()).unwrap();

    assert_eq!(db.write(&before).unwrap(), Decision::Conflict);
    assert_eq!(
        db.get(&key(Namespace::System, b"mount/db"), None).unwrap(),
        None
    );
    assert_eq!(
        db.write(&batch(4, ops)).unwrap(),
        Decision::Committed(version(3, 2).revision)
    );
    assert_eq!(
        db.get(&catalog(), None).unwrap().unwrap().version,
        version(1, 1)
    );
}

#[test]
fn one_winner_per_version() {
    let db = MemoryLedger::default();
    db.write(&seed()).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let run = |id| {
        let candidate = batch(id, vec![(managed(), replace(version(2, 1), id as u8))]);
        barrier.wait();
        db.write(&candidate).unwrap()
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
            assert_eq!(db.get(&managed(), None).unwrap(), record(2, 2, id as u8));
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
    let db = MemoryLedger::default();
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
    assert!(db.get(&catalog(), future).is_err());
    let nil = Namespace::Database(DatabaseId::nil());
    for k in [
        key(nil, b"x"),
        key(Namespace::System, b""),
        key(Namespace::Database(DatabaseId::from_u128(1)), b""),
    ] {
        assert!(db.get(&k, None).is_err());
        assert!(WriteBatch::new(AttemptId::new_v7(), vec![(k, create(1))]).is_err());
    }
    assert!(
        db.scan(&ScanOptions {
            at: future,
            ..all.clone()
        })
        .is_err()
    );
    db.write(&seed()).unwrap();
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
    let db = MemoryLedger::default();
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
    db.write(&batch(1, ops)).unwrap();
    for (i, ns) in scopes.into_iter().enumerate() {
        let k = key(ns, &[255]);
        let expected = record(i as u128 + 1, 1, 1).unwrap();
        assert_eq!(db.get(&k, None).unwrap(), Some(expected.clone()));
        let page = db.scan(&scan(ns)).unwrap();
        assert_eq!(page.entries, vec![(k, expected)]);
        assert_eq!(page.next_after, None);
    }
}

#[test]
fn prefix_pages_keep_the_first_revision_across_writes() {
    let db = MemoryLedger::default();
    let system = Namespace::System;
    let a = key(system, &[255]);
    let b = key(system, &[255, 0]);
    let c = key(system, &[255, 255]);
    db.write(&batch(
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
            db.write(&batch(
                2,
                vec![
                    (a.clone(), WriteOp::Delete(version(1, 1))),
                    (b.clone(), WriteOp::Delete(version(2, 1))),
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

#[test]
fn instances_own_their_records_identities_and_decisions() {
    let a = MemoryLedger::new();
    let b = MemoryLedger::default();
    let first = Decision::Committed(version(1, 1).revision);
    assert_eq!(a.write(&seed()).unwrap(), first);
    assert_eq!(b.revision().unwrap(), None);
    assert_eq!(b.get(&catalog(), None).unwrap(), None);
    assert_eq!(b.decision(seed().attempt()).unwrap(), None);
    // Reuse the attempt and identity with different contents in another instance.
    let other = batch(1, vec![(managed(), create(1))]);
    assert_eq!(b.write(&other).unwrap(), first);
    assert_eq!(a.get(&managed(), None).unwrap(), record(2, 1, 1));
    assert_eq!(b.get(&managed(), None).unwrap(), record(1, 1, 1));
    drop(a);

    let fresh = MemoryLedger::new();
    assert_eq!(fresh.revision().unwrap(), None);
    assert_eq!(fresh.decision(seed().attempt()).unwrap(), None);
    assert_eq!(fresh.get(&managed(), None).unwrap(), None);
    assert_eq!(fresh.write(&seed()).unwrap(), first);
    assert_eq!(b.write(&other).unwrap(), first);
}

#[test]
fn page_lookahead_skips_tombstones_and_stops_at_prefix_end() {
    let store = MemoryLedger::new();
    let a = key(Namespace::System, b"a");
    let hidden = key(Namespace::System, b"aa");
    let b = key(Namespace::System, b"b");
    store
        .write(&batch(
            1,
            vec![
                (a.clone(), create(1)),
                (hidden.clone(), create(2)),
                (b, create(3)),
            ],
        ))
        .unwrap();
    store
        .write(&batch(2, vec![(hidden, WriteOp::Delete(version(2, 1)))]))
        .unwrap();
    let options = ScanOptions {
        prefix: b"a".to_vec(),
        limit: 1,
        ..scan(Namespace::System)
    };
    let page = store.scan(&options).unwrap();
    assert_eq!(page.entries, vec![(a.clone(), record(1, 1, 1).unwrap())]);
    assert_eq!(page.next_after, None);
    let empty = store
        .scan(&ScanOptions {
            after: Some(a.key),
            at: page.revision,
            ..options
        })
        .unwrap();
    assert!(empty.entries.is_empty());
    assert_eq!(empty.next_after, None);
}

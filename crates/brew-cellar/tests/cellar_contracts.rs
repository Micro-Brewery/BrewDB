//! Comprehensive contract & P0 regression tests for `brew-cellar`:
//! `WriteId`, `FileSeq`, `CellarFileStats`, `TableReadView`, `ReadView`, `Visibility`,
//! `DeleteKind`, `CommitPinGuard`, `ManualClock`, 64-bit bitmap filtering, and RYOW overlay.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use brew_cellar::{
    CellarFileStats, CommitPinGuard, DEFAULT_HEAD_CONFIRM_TIMEOUT, DEFAULT_RETENTION_WINDOW,
    DeleteEvent, DeleteKind, FileSeq, ManualClock, MonotonicClock, MonotonicInstant,
    OverlayDecision, OverlayVisibility, RangeVisibility, ReadView, SeqWatermark, TableReadView,
    Visibility, WriteId,
};
use brew_common::{CommitNumber, ErrorKind, SequenceNumber, TableId};
use brew_txn::ViewLag;

#[test]
fn cellar_ids_and_file_stats() {
    let w1 = WriteId::new_v7();
    let w2 = WriteId::new_v7();
    assert_eq!(w1.version(), 7);
    assert!(w1 < w2);

    let fs = FileSeq::new(7);
    assert_eq!(fs.next_checked(), Some(FileSeq::new(8)));
    assert_eq!(fs.checked_add(3), Some(FileSeq::new(10)));
    assert_eq!(fs.checked_sub(7), Some(FileSeq::ZERO));
    assert_eq!(fs.checked_sub(8), None);
    assert_eq!(FileSeq::MAX.next_checked(), None);
    assert_eq!("7".parse::<FileSeq>().unwrap(), fs);

    let stats = CellarFileStats {
        row_count: 1000,
        uncompressed_bytes: Some(8192),
        on_disk_bytes: 2048,
        exact: true,
    };
    assert!(stats.exact);
}

#[test]
fn p0_multi_dv_pruning_same_seq_delete_and_zero_negative_row_seq() {
    let wm = SeqWatermark::try_new(SequenceNumber::new(100)).unwrap();

    // P0 #1: Multi-DV pruning prevents future tombstone (del_seq=120 > hw=100)
    // from masking an earlier in-snapshot delete (del_seq=60 <= hw=100)!
    let overlapping_dvs = [
        DeleteEvent::key(SequenceNumber::new(60)),
        DeleteEvent::key(SequenceNumber::new(120)),
    ];
    assert_eq!(
        wm.effective_delete_seq(&overlapping_dvs),
        Some(SequenceNumber::new(60))
    );
    assert!(!wm.is_row_visible(SequenceNumber::new(50), &overlapping_dvs));
    // Re-inserted at seq=80 (> 60, <= 100) remains visible even though deleted later at 120!
    assert!(wm.is_row_visible(SequenceNumber::new(80), &overlapping_dvs));
    // Only post-snapshot delete (120 > 100) does NOT hide seq=50
    assert!(wm.is_row_visible(
        SequenceNumber::new(50),
        &[DeleteEvent::key(SequenceNumber::new(120))]
    ));

    // P0 #2: DeleteKind::Key and DeleteKind::Position unified at row_seq == del_seq (aligned with query-engine.md)
    let key_del_60 = [DeleteEvent {
        seq: SequenceNumber::new(60),
        kind: DeleteKind::Key,
    }];
    let pos_del_60 = [DeleteEvent {
        seq: SequenceNumber::new(60),
        kind: DeleteKind::Position,
    }];
    assert!(!wm.is_row_visible(SequenceNumber::new(59), &key_del_60));
    assert!(!wm.is_row_visible(SequenceNumber::new(60), &key_del_60));
    assert!(wm.is_row_visible(SequenceNumber::new(61), &key_del_60));
    assert!(!wm.is_row_visible(SequenceNumber::new(60), &pos_del_60));
    assert!(wm.is_row_visible(SequenceNumber::new(61), &pos_del_60));

    // P0 #3: Empty table (seq_high_water == 0) must NEVER treat seq == 0 or negative seq as visible
    let empty_wm = SeqWatermark::try_new(SequenceNumber::ZERO).unwrap();
    assert!(!empty_wm.is_valid_seq_visible(SequenceNumber::ZERO));
    assert!(!empty_wm.is_valid_seq_visible(SequenceNumber::new(-1)));
    assert!(!empty_wm.is_valid_seq_visible(SequenceNumber::MIN));
    assert!(!empty_wm.is_row_visible(SequenceNumber::ZERO, &[]));
    assert!(!empty_wm.is_row_visible(SequenceNumber::new(-5), &[]));

    // Negative seq_high_water rejected on construction
    assert_eq!(
        SeqWatermark::try_new(SequenceNumber::new(-1))
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn p0_table_read_view_checked_invariants_overflow_expiry_and_commit_pin() {
    assert_eq!(DEFAULT_HEAD_CONFIRM_TIMEOUT, Duration::from_secs(10));
    assert_eq!(DEFAULT_RETENTION_WINDOW, Duration::from_secs(3600));

    let clock = ManualClock::new(MonotonicInstant::from_secs(1000).unwrap());
    let table_id = TableId::new_v7();
    let commit = CommitNumber::new(10);

    // Nil table_id rejected
    assert_eq!(
        TableReadView::try_new(
            TableId::nil(),
            commit,
            SequenceNumber::new(10),
            ViewLag::default(),
            clock.now(),
            CommitPinGuard::detached(TableId::nil(), commit),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );

    // Mismatched CommitPinGuard rejected
    assert_eq!(
        TableReadView::try_new(
            table_id,
            commit,
            SequenceNumber::new(10),
            ViewLag::default(),
            clock.now(),
            CommitPinGuard::detached(table_id, CommitNumber::new(99)),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );

    // T <= max(S, G) rejected (never silently clamped to zero!)
    assert_eq!(
        TableReadView::try_with_timeouts(
            table_id,
            commit,
            SequenceNumber::new(10),
            ViewLag::bounded(Duration::from_secs(10)),
            clock.now(),
            Duration::from_secs(10),
            Duration::from_secs(10),
            CommitPinGuard::detached(table_id, commit),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        TableReadView::try_with_timeouts(
            table_id,
            commit,
            SequenceNumber::new(10),
            ViewLag::bounded(Duration::from_secs(4000)),
            clock.now(),
            DEFAULT_HEAD_CONFIRM_TIMEOUT,
            DEFAULT_RETENTION_WINDOW,
            CommitPinGuard::detached(table_id, commit),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );

    // Duration::MAX overflow returns Err(InvalidInput) instead of panicking!
    assert_eq!(
        TableReadView::try_with_timeouts(
            table_id,
            commit,
            SequenceNumber::new(10),
            ViewLag::LINEARIZABLE,
            MonotonicInstant::MAX,
            Duration::from_secs(1),
            Duration::MAX,
            CommitPinGuard::detached(table_id, commit),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );

    // Valid view with RAII CommitPinGuard and half-open [confirmed_at, deadline) expiration
    let released = Arc::new(AtomicUsize::new(0));
    let released_clone = Arc::clone(&released);
    let pin = CommitPinGuard::new(
        table_id,
        commit,
        Some(Arc::new(move || {
            released_clone.fetch_add(1, Ordering::SeqCst);
        })),
    );
    let t0 = clock.now();
    let view = TableReadView::try_new(
        table_id,
        commit,
        SequenceNumber::new(100),
        ViewLag::default(),
        t0,
        pin,
    )
    .unwrap();
    assert_eq!(view.effective_retention(), Duration::from_secs(3590));
    assert!(!view.is_expired_at(t0));

    // 1ns before deadline is still valid; exact deadline (now == deadline) IS expired!
    let almost = MonotonicInstant::from_nanos(view.deadline().as_nanos() - 1);
    assert!(!view.is_expired_at(almost));
    assert!(view.check_not_expired(almost).is_ok());

    let exact_deadline = view.deadline();
    assert!(view.is_expired_at(exact_deadline));
    let err = view.check_not_expired(exact_deadline).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::QueryExpired);
    assert_eq!(err.metadata().table_ids, vec![table_id]);

    // Verify TableReadView through Visibility trait object as well
    let vis: &dyn Visibility = &view;
    assert_eq!(vis.seq_high_water(), SequenceNumber::new(100));
    assert!(vis.is_seq_visible(SequenceNumber::new(1)));
    assert!(!vis.is_seq_visible(SequenceNumber::ZERO));
    assert!(!vis.is_row_visible(
        SequenceNumber::new(50),
        &[
            DeleteEvent::key(SequenceNumber::new(60)),
            DeleteEvent::key(SequenceNumber::new(120)),
        ]
    ));

    drop(view);
    assert_eq!(released.load(Ordering::SeqCst), 1);
}

#[test]
fn p0_read_view_pin_once_and_earliest_deadline_fast_path() {
    let t0 = MonotonicInstant::from_secs(100).unwrap();
    let t1 = TableId::new_v7();
    let t2 = TableId::new_v7();

    let v1 = Arc::new(
        TableReadView::try_with_timeouts(
            t1,
            CommitNumber::new(5),
            SequenceNumber::new(50),
            ViewLag::LINEARIZABLE,
            t0,
            Duration::from_secs(10),
            Duration::from_secs(100), // effective = 90s -> deadline = 190s
            CommitPinGuard::detached(t1, CommitNumber::new(5)),
        )
        .unwrap(),
    );
    let v1_dup = Arc::new(
        TableReadView::try_with_timeouts(
            t1,
            CommitNumber::new(6),
            SequenceNumber::new(60),
            ViewLag::LINEARIZABLE,
            t0,
            Duration::from_secs(10),
            Duration::from_secs(100),
            CommitPinGuard::detached(t1, CommitNumber::new(6)),
        )
        .unwrap(),
    );
    let v2 = Arc::new(
        TableReadView::try_with_timeouts(
            t2,
            CommitNumber::new(2),
            SequenceNumber::new(20),
            ViewLag::LINEARIZABLE,
            t0,
            Duration::from_secs(10),
            Duration::from_secs(50), // effective = 40s -> deadline = 140s (earlier!)
            CommitPinGuard::detached(t2, CommitNumber::new(2)),
        )
        .unwrap(),
    );

    let mut rv = ReadView::new();
    rv.pin_once(Arc::clone(&v1)).unwrap();

    // P0 #5: pin_once refuses to overwrite an already-pinned table!
    assert_eq!(
        rv.pin_once(v1_dup).unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(rv.get(t1).unwrap().commit(), CommitNumber::new(5));

    // get_or_pin returns existing view without calling constructor
    let pinned_t1 = rv
        .get_or_pin(t1, || {
            panic!("constructor must not run for already-pinned table")
        })
        .unwrap();
    assert_eq!(pinned_t1.commit(), CommitNumber::new(5));

    rv.pin_once(Arc::clone(&v2)).unwrap();
    assert_eq!(rv.len(), 2);
    assert_eq!(rv.earliest_deadline(), Some(v2.deadline()));

    // Before earliest_deadline (139s) passes in O(1); at 140s fails naming t2!
    assert!(
        rv.check_all_not_expired(MonotonicInstant::from_secs(139).unwrap())
            .is_ok()
    );
    let expired_err = rv
        .check_all_not_expired(MonotonicInstant::from_secs(140).unwrap())
        .unwrap_err();
    assert_eq!(expired_err.kind(), ErrorKind::QueryExpired);
    assert_eq!(expired_err.metadata().table_ids, vec![t2]);
}

#[derive(Debug)]
struct TestRyowAnd2PcOverlay {
    ryow_visible_seq: SequenceNumber,
    unresolved_2pc_seq: SequenceNumber,
}

impl OverlayVisibility for TestRyowAnd2PcOverlay {
    fn decide_row(&self, row_seq: SequenceNumber) -> OverlayDecision {
        if row_seq == self.ryow_visible_seq {
            OverlayDecision::Visible
        } else if row_seq == self.unresolved_2pc_seq {
            OverlayDecision::Hidden
        } else {
            OverlayDecision::DeferToSnapshot
        }
    }
}

#[test]
fn p0_range_fast_path_64bit_bitmap_filter_and_overlay_hook() {
    let wm = SeqWatermark::try_new(SequenceNumber::new(100)).unwrap();

    // Range fast-path classification
    assert_eq!(
        wm.classify_seq_range(SequenceNumber::new(1), SequenceNumber::new(100)),
        RangeVisibility::AllVisible
    );
    assert_eq!(
        wm.classify_seq_range(SequenceNumber::new(101), SequenceNumber::new(200)),
        RangeVisibility::NoneVisible
    );
    assert_eq!(
        wm.classify_seq_range(SequenceNumber::new(-10), SequenceNumber::ZERO),
        RangeVisibility::NoneVisible
    );
    assert_eq!(
        wm.classify_seq_range(SequenceNumber::new(50), SequenceNumber::new(150)),
        RangeVisibility::Mixed
    );
    assert_eq!(
        wm.classify_seq_range(SequenceNumber::ZERO, SequenceNumber::new(50)),
        RangeVisibility::Mixed
    );

    // 64-bit bitmap filter cross-checked bit-for-bit against scalar reference model across 130 rows (> 2 words)
    let mut seqs = Vec::with_capacity(130);
    let mut del_vecs: Vec<Vec<DeleteEvent>> = Vec::with_capacity(130);
    let mut state: u64 = 0x1234_5678_9ABC_DEF0;
    let mut next_rand = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state
    };

    for i in 0..130 {
        let row_seq = match i {
            0 => SequenceNumber::ZERO,
            1 => SequenceNumber::new(-7),
            2 => SequenceNumber::new(100),
            3 => SequenceNumber::new(101),
            _ => SequenceNumber::new(((next_rand() % 150) as i64) - 10),
        };
        seqs.push(row_seq);

        let num_dels = (next_rand() % 4) as usize;
        let mut dels = Vec::with_capacity(num_dels);
        for _ in 0..num_dels {
            let ds = SequenceNumber::new(((next_rand() % 150) as i64) - 5);
            let ev = if next_rand() & 1 == 0 {
                DeleteEvent::key(ds)
            } else {
                DeleteEvent::position(ds)
            };
            dels.push(ev);
        }
        del_vecs.push(dels);
    }

    let del_slices: Vec<&[DeleteEvent]> = del_vecs.iter().map(Vec::as_slice).collect();
    let mut words = vec![u64::MAX; 4]; // prefill with 1s to verify unused tail bits are cleared
    let count = wm
        .filter_rows_with_deletes_into_bitmap(&seqs, &del_slices, &mut words)
        .unwrap();

    let mut expected_count = 0usize;
    for (i, (&seq, &dels)) in seqs.iter().zip(del_slices.iter()).enumerate() {
        let expected = wm.is_row_visible(seq, dels);
        let actual = ((words[i / 64] >> (i % 64)) & 1) == 1;
        assert_eq!(actual, expected, "bitmap mismatch at row {i} (seq={seq})");
        if expected {
            expected_count += 1;
        }
    }
    assert_eq!(count, expected_count);
    assert_eq!(words[3], 0, "extra trailing words must be zeroed");

    // Undersized bitmap buffer rejected
    let mut too_small = [0u64; 1];
    assert_eq!(
        wm.filter_seqs_into_bitmap(&seqs, &mut too_small)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );

    // RYOW & unresolved 2PC overlay hook
    let overlay = TestRyowAnd2PcOverlay {
        ryow_visible_seq: SequenceNumber::new(150), // above hw=100, visible via RYOW
        unresolved_2pc_seq: SequenceNumber::new(50), // within hw=100, hidden by unresolved 2PC
    };
    assert!(wm.is_row_visible_with_overlay(SequenceNumber::new(150), &[], Some(&overlay)));
    assert!(!wm.is_row_visible_with_overlay(SequenceNumber::new(50), &[], Some(&overlay)));
    assert!(wm.is_row_visible_with_overlay(SequenceNumber::new(40), &[], Some(&overlay)));
}

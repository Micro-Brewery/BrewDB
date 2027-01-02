//! Logical state transitions are independent of the Catalog and physical leaf layout.
use brew_cellar::{
    Action, Checkpoint, Commit, CommitNumber, DataFile, FileSeq, GenerationId, LeafId,
    PartitionSpec, SequenceNumber, SortOrder, TableId, TableMetadata, TableMetadataParts,
    TableSchema, TableState, TxnId,
};
use brew_common::{Column, ColumnId, Field, LogicalType};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

const GENERATION: GenerationId = GenerationId(NonZeroU64::MIN);

fn genesis() -> TableState {
    let id = ColumnId::new(1);
    let metadata = TableMetadata::try_new(TableMetadataParts {
        table_id: TableId::new_v7(),
        format_version: 1,
        features: Default::default(),
        schemas: vec![TableSchema {
            id: 1,
            columns: vec![Column {
                id,
                field: Field::non_null("a", LogicalType::Int32),
            }],
        }],
        current_schema_id: 1,
        last_column_id: id,
        primary_key: vec![],
        partition_specs: vec![PartitionSpec {
            id: 1,
            fields: vec![],
        }],
        default_partition_spec_id: 1,
        sort_orders: vec![SortOrder {
            id: 1,
            fields: vec![],
        }],
        default_sort_order_id: 1,
        ttl: None,
        properties: Default::default(),
    })
    .unwrap();
    TableState::new(
        Arc::new(metadata),
        GENERATION,
        NonZeroUsize::new(3).unwrap(),
    )
}

fn id(n: u64) -> FileSeq {
    FileSeq(NonZeroU64::new(n).unwrap())
}

fn file(n: u64, seq: i64) -> DataFile {
    DataFile {
        file_seq: id(n),
        generation_id: GENERATION,
        row_count: 1,
        byte_size: 1024,
        min_seq: SequenceNumber::new(seq),
        max_seq: SequenceNumber::new(seq),
        schema_id: 1,
        partition_spec_id: 1,
        sort_order_id: 1,
        partition: vec![],
    }
}

fn commit(table: &TableState, number: u64, seq: i64, actions: Vec<Action>) -> Commit {
    Commit {
        table_id: table.metadata().table_id(),
        number: CommitNumber::new(number),
        txn_id: TxnId::new_v7(),
        seq_high_water: SequenceNumber::new(seq),
        actions,
    }
}

fn assert_state(state: &TableState, number: u64, seq: i64, files: &[DataFile]) {
    assert_eq!(state.commit(), CommitNumber::new(number));
    assert_eq!(state.seq_high_water(), SequenceNumber::new(seq));
    assert_eq!(state.generation_id(), GENERATION);
    assert_eq!(state.manifest().len(), files.len());
    let mut actual: Vec<_> = state.manifest().files().map(|f| f.to_owned()).collect();
    actual.sort_unstable_by_key(|f| f.file_seq);
    assert_eq!(actual, files, "wrong file set at commit {number}");
}

#[test]
fn invalid_commits_leave_the_prefix_unchanged() {
    let start = genesis();
    let first = commit(&start, 1, 5, vec![Action::AddFiles(vec![file(1, 5)])]);
    let state = start.apply(&first).unwrap();
    assert!(state.apply(&first).is_err());
    let append = || Action::AddFiles(vec![file(2, 9)]);
    let mut wrong_table = commit(&state, 2, 9, vec![append()]);
    wrong_table.table_id = TableId::new_v7();
    let mut foreign = file(3, 9);
    foreign.generation_id = GenerationId(NonZeroU64::new(2).unwrap());
    for bad in [
        wrong_table,
        Commit {
            txn_id: TxnId::nil(),
            ..commit(&state, 2, 9, vec![append()])
        },
        commit(&state, 3, 9, vec![append()]),
        commit(&state, 2, 5, vec![]),
        commit(&state, 2, 4, vec![Action::RemoveFiles(vec![id(1)])]),
        commit(&state, 2, 5, vec![Action::RemoveFiles(vec![id(1)])]),
        commit(
            &state,
            2,
            9,
            vec![Action::AddFiles(vec![file(2, 5), file(3, 9)])],
        ),
        commit(&state, 2, 8, vec![append()]),
        commit(
            &state,
            2,
            9,
            vec![append(), Action::AddFiles(vec![foreign])],
        ),
        commit(
            &state,
            2,
            9,
            vec![append(), Action::RemoveFiles(vec![id(99)])],
        ),
    ] {
        assert!(state.apply(&bad).is_err());
        assert_state(&state, 1, 5, &[file(1, 5)]);
    }
    let valid = commit(&state, 2, 9, vec![append()]);
    let retry = state.apply_for_write(&valid).unwrap();
    assert_state(&retry, 2, 9, &[file(1, 5), file(2, 9)]);
    assert!(start.replay([&first, &valid, &valid]).is_err());
    assert_state(&start, 0, 0, &[]);
}

#[test]
fn replacement_checks_each_input_group_independently() {
    let start = genesis();
    let state = start
        .apply(&commit(
            &start,
            1,
            9,
            vec![Action::AddFiles(vec![file(1, 4), file(2, 9)])],
        ))
        .unwrap();
    let replace = |input, output, seq| Action::ReplaceFiles {
        removed: vec![id(input)],
        added: vec![file(output, seq)],
    };
    // Only the state knows the input bounds. Replay must reject swapped
    // outputs even though the global extrema survive the round trip.
    let swapped = commit(&state, 2, 9, vec![replace(1, 3, 9), replace(2, 4, 4)]);
    for bad in [
        Commit::decode(&swapped.encode().unwrap()).unwrap(),
        commit(&state, 2, 10, vec![replace(1, 3, 4)]),
        commit(&state, 2, 9, vec![replace(2, 4, 9), replace(2, 5, 9)]),
        commit(&state, 2, 9, vec![replace(3, 4, 4)]),
        commit(
            &state,
            2,
            10,
            vec![replace(1, 3, 4), Action::AddFiles(vec![file(4, 10)])],
        ),
        commit(
            &state,
            2,
            10,
            vec![replace(1, 3, 4), Action::RemoveFiles(vec![id(2)])],
        ),
    ] {
        assert!(state.apply(&bad).is_err());
    }
    let valid = commit(&state, 2, 9, vec![replace(1, 3, 4), replace(2, 4, 9)]);
    let next = state
        .apply(&Commit::decode(&valid.encode().unwrap()).unwrap())
        .unwrap();
    assert_state(&next, 2, 9, &[file(3, 4), file(4, 9)]);
}

#[test]
fn schema_transition_keeps_history_and_replay_ignores_writer_only_features() {
    let start = genesis();
    let state = start
        .apply(&commit(
            &start,
            1,
            1,
            vec![Action::AddFiles(vec![file(1, 1)])],
        ))
        .unwrap();
    let mut parts = state.metadata().parts().clone();
    let mut renamed = parts.schemas[0].clone();
    renamed.id = 2;
    renamed.columns[0].field.name = "b".into();
    parts.schemas.push(renamed);
    parts.current_schema_id = 2;
    let set = |parts| Action::SetMetadata(Arc::new(TableMetadata::try_new(parts).unwrap()));
    let mut added = file(2, 2);
    added.schema_id = 2;
    let change = commit(
        &state,
        2,
        2,
        vec![set(parts.clone()), Action::AddFiles(vec![added.clone()])],
    );
    let evolved = state.apply_for_write(&change).unwrap();
    let change = Commit::decode(&change.encode().unwrap()).unwrap();
    assert_eq!(state.apply(&change).unwrap().metadata(), evolved.metadata());
    assert_eq!(state.metadata().current_schema().id, 1);
    assert_eq!(evolved.metadata().current_schema().id, 2);
    assert_state(&evolved, 2, 2, &[file(1, 1), added]);
    for actions in [
        vec![set(parts.clone()), set(parts.clone())],
        vec![Action::AddFiles(vec![file(2, 2)]), set(parts.clone())],
        vec![set(parts.clone()), Action::AddFiles(vec![file(1, 2)])],
    ] {
        assert!(state.apply(&commit(&state, 2, 2, actions)).is_err());
        assert_eq!(state.metadata().current_schema().id, 1);
        assert_state(&state, 1, 1, &[file(1, 1)]);
    }
    let mut tampered = parts.clone();
    tampered.schemas[0].columns[0].field.name = "c".into();
    assert!(
        state
            .apply(&commit(&state, 2, 1, vec![set(tampered)]))
            .is_err()
    );
    parts.features.writer.insert("future".into());
    let upgrade = commit(&evolved, 3, 2, vec![set(parts)]);
    assert!(evolved.apply_for_write(&upgrade).is_err());
    let recovered = state.checkpoint().replay([&change, &upgrade]).unwrap();
    let append = commit(
        &recovered,
        4,
        3,
        vec![Action::AddFiles(vec![DataFile {
            schema_id: 2,
            ..file(3, 3)
        }])],
    );
    assert!(recovered.apply_for_write(&append).is_err());
    assert_eq!(recovered.apply(&append).unwrap().manifest().len(), 3);
}

#[test]
fn full_replay_matches_checkpoints_and_a_flat_model_for_100k_commits() {
    let start = genesis();
    let mut state = start.clone();
    let mut history = Vec::new();
    let mut saved = start.checkpoint();
    let mut saved_files = Vec::new();
    let mut saved_seq = 0;
    let mut model: Vec<DataFile> = Vec::new();
    let mut seed = 0x97db_912a_1234_efab_u64;
    let mut seq = 0;
    for n in 1..=100_000 {
        // Bound the live working set, keeping the oracle a sorted flat vector.
        // Alternate file-number order within pairs to simulate independent ranges.
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let key = ((n - 1) ^ 1) + 1;
        let op = (seed >> 32) % 5;
        let action = if model.is_empty() || (model.len() < 10 && op < 2) {
            seq += 1 + (seed % 3) as i64;
            let f = file(key, seq);
            model.push(f.clone());
            Action::AddFiles(vec![f])
        } else {
            let old = model.remove(seed as usize % model.len());
            if op < 4 {
                seq += 1;
                Action::RemoveFiles(vec![old.file_seq])
            } else {
                let new = DataFile {
                    file_seq: id(key),
                    ..old.clone()
                };
                model.push(new.clone());
                Action::ReplaceFiles {
                    removed: vec![old.file_seq],
                    added: vec![new],
                }
            }
        };
        model.sort_unstable_by_key(|f| f.file_seq);
        let next = commit(&start, n, seq, vec![action]);
        state = state.apply_for_write(&next).unwrap();
        // The live state sees the original. Both replay paths see only
        // decoded commits, including those before a manifest recluster.
        let decoded = Commit::decode(&next.encode().unwrap()).unwrap();
        assert_eq!(decoded, next);
        history.push(decoded);
        assert_state(&state, n, seq, &model);
        if n % 4093 == 0 || n == 100_000 {
            let floor = saved.commit().get();
            assert_state(&saved, floor, saved_seq, &saved_files);
            let checkpoint = saved.encode_checkpoint().unwrap();
            let restored = checkpoint
                .recover(
                    start.metadata().table_id(),
                    GENERATION,
                    state.commit(),
                    &history[floor as usize..],
                )
                .unwrap();
            assert_eq!(restored.metadata(), state.metadata());
            assert_state(&restored, n, seq, &model);
            saved = state.checkpoint();
            assert!(std::ptr::eq(saved.manifest(), state.manifest()));
            if n % 2 == 1 {
                saved = saved.recluster().unwrap();
            }
            saved_files = model.clone();
            saved_seq = seq;
        }
    }
    let full = start.replay(&history).unwrap();
    assert_state(&full, 100_000, seq, &model);
    assert_eq!(full.metadata(), start.metadata());
    assert_state(&start, 0, 0, &[]);
}

#[test]
fn compaction_across_sealed_and_inline_files_retains_historical_bounds() {
    let start = genesis();
    let files: Vec<_> = (1..=4).map(|i| file(i, 2 * i as i64)).collect();
    let append = commit(&start, 1, 8, vec![Action::AddFiles(files.clone())]);
    let state = start.apply(&append).unwrap();
    let merged = DataFile {
        min_seq: SequenceNumber::new(2),
        row_count: 2,
        ..file(5, 8)
    };
    let replace = commit(
        &state,
        2,
        8,
        vec![Action::ReplaceFiles {
            removed: vec![id(1), id(4)],
            added: vec![merged.clone()],
        }],
    );
    let next = state.apply_for_write(&replace).unwrap();
    assert_state(&next, 2, 8, &[file(2, 4), file(3, 6), merged]);
    assert_state(&state, 1, 8, &files);
}

#[test]
fn metadata_changes_cannot_reassign_reserved_ids_or_destroy_layout_history() {
    let state = genesis();
    let mut parts = state.metadata().parts().clone();
    let set = |p| Action::SetMetadata(Arc::new(TableMetadata::try_new(p).unwrap()));
    parts.last_column_id = ColumnId::new(5);
    let reserved = state
        .apply(&commit(&state, 1, 0, vec![set(parts.clone())]))
        .unwrap();
    let mut next = parts.clone();
    let mut schema = next.schemas[0].clone();
    schema.id = 2;
    schema.columns.push(Column {
        id: ColumnId::new(3),
        field: Field::new("reserved", LogicalType::Int32, true),
    });
    next.schemas.push(schema);
    next.current_schema_id = 2;
    let mut spec = parts.clone();
    spec.partition_specs[0].id = 2;
    spec.default_partition_spec_id = 2;
    let mut sort = parts.clone();
    sort.sort_orders[0].id = 2;
    sort.default_sort_order_id = 2;
    let mut pk = parts.clone();
    pk.primary_key.push(ColumnId::new(1));
    for change in [next, spec, sort, pk, state.metadata().parts().clone()] {
        assert!(
            reserved
                .apply(&commit(&reserved, 2, 0, vec![set(change)]))
                .is_err()
        );
    }
}

#[test]
fn commit_and_sequence_number_boundaries_and_isolation() {
    use std::any::TypeId;
    assert_eq!(size_of::<CommitNumber>(), size_of::<u64>());
    assert_eq!(size_of::<SequenceNumber>(), size_of::<i64>());
    assert_ne!(TypeId::of::<CommitNumber>(), TypeId::of::<SequenceNumber>());
    let c0 = CommitNumber::ZERO;
    let c1 = c0.next_checked().unwrap();
    assert_eq!(c1.get(), 1);
    assert_eq!(c1.checked_add(9), Some(CommitNumber::new(10)));
    assert_eq!(c1.checked_sub(1), Some(CommitNumber::ZERO));
    assert_eq!(c0.checked_sub(1), None);
    assert_eq!(CommitNumber::MAX.next_checked(), None);
    assert_eq!("42".parse::<CommitNumber>().unwrap(), CommitNumber::new(42));
    assert!("-1".parse::<CommitNumber>().is_err());

    let s_neg = SequenceNumber::new(-5);
    let s0 = SequenceNumber::ZERO;
    let s1 = s0.next_checked().unwrap();
    assert!(s_neg < s0 && s0 < s1);
    assert!(!s_neg.is_valid_row_seq());
    assert!(!s_neg.is_valid_high_water());
    assert!(!s0.is_valid_row_seq());
    assert!(s0.is_valid_high_water());
    assert!(s1.is_valid_row_seq());
    assert!(s1.is_valid_high_water());
    assert_eq!(s1.checked_add(9), Some(SequenceNumber::new(10)));
    assert_eq!(s1.checked_sub(1), Some(SequenceNumber::ZERO));
    assert_eq!(SequenceNumber::MAX.next_checked(), None);
    assert_eq!(SequenceNumber::MIN.checked_sub(1), None);
    assert_eq!("-5".parse::<SequenceNumber>().unwrap(), s_neg);
}

#[test]
fn masked_leaves_keep_their_identity_across_schema_changes_and_recovery() {
    let start = genesis();
    let table = start.metadata().table_id();
    let files: Vec<_> = (1..=4).map(|i| file(i, 7)).collect();
    let append = commit(&start, 1, 7, vec![Action::AddFiles(files.clone())]);
    let first = start.apply(&append).unwrap();
    let before = first.encode_checkpoint().unwrap();
    let refs = Checkpoint::leaf_refs(&before.root).unwrap();
    assert_eq!(refs.len(), 1);
    let leaf = &refs[0];
    assert_eq!((leaf.id.version(), leaf.id.variant()), (7, 2));
    assert_eq!(leaf.length, before.leaves[&leaf.id].len() as u64);

    let mut parts = first.metadata().parts().clone();
    let mut renamed = parts.schemas[0].clone();
    renamed.id = 2;
    renamed.columns[0].field.name = "renamed".into();
    parts.schemas.push(renamed);
    parts.current_schema_id = 2;
    let change = commit(
        &first,
        2,
        10,
        vec![
            Action::SetMetadata(Arc::new(TableMetadata::try_new(parts).unwrap())),
            Action::RemoveFiles(vec![id(2)]),
        ],
    );
    let after = first.apply(&change).unwrap().encode_checkpoint().unwrap();
    assert_eq!(Checkpoint::leaf_refs(&after.root).unwrap(), refs);
    assert!(Arc::ptr_eq(
        &before.leaves[&leaf.id],
        &after.leaves[&leaf.id]
    ));
    let recovered = after.recover(table, GENERATION, change.number, []).unwrap();
    assert_eq!(recovered.metadata().current_schema().id, 2);
    assert_state(&recovered, 2, 10, &[file(1, 7), file(3, 7), file(4, 7)]);
    let again = recovered.encode_checkpoint().unwrap();
    let via_suffix = before
        .recover(table, GENERATION, change.number, [&change])
        .unwrap();
    assert_eq!(via_suffix.encode_checkpoint().unwrap().root, after.root);
    assert_eq!(again.root, after.root);
    assert_eq!(again.leaves, after.leaves);
    let repacked = recovered.recluster().unwrap().encode_checkpoint().unwrap();
    assert_eq!(repacked.leaves.len(), 1);
    assert!(!repacked.leaves.contains_key(&leaf.id));
    let original = before
        .recover(table, GENERATION, append.number, [])
        .unwrap();
    assert_state(&original, 1, 7, &files);
}

#[test]
fn recovery_requires_matching_objects_identity_and_exact_suffix() {
    let start = genesis();
    let table = start.metadata().table_id();
    let append = commit(
        &start,
        1,
        3,
        vec![Action::AddFiles((1..=6).map(|i| file(i, 3)).collect())],
    );
    let checkpoint = start.apply(&append).unwrap().encode_checkpoint().unwrap();
    let target = append.number;
    let recover = |c: &Checkpoint| c.recover(table, GENERATION, target, []);
    assert_eq!(recover(&checkpoint).unwrap().manifest().len(), 6);
    let refs = Checkpoint::leaf_refs(&checkpoint.root).unwrap();
    let mut missing = checkpoint.clone();
    let key = refs[0].id;
    let detached = missing.leaves.remove(&key).unwrap();
    missing.leaves.insert(LeafId::new_v7(), detached);
    assert!(recover(&missing).is_err());
    let mut swapped = checkpoint.clone();
    swapped
        .leaves
        .insert(key, checkpoint.leaves[&refs[1].id].clone());
    assert!(recover(&swapped).is_err());
    let mut corrupt = checkpoint.clone();
    Arc::make_mut(corrupt.leaves.get_mut(&key).unwrap())[0] ^= 1;
    assert!(recover(&corrupt).is_err());
    let mut truncated = checkpoint.clone();
    truncated.root.pop();
    assert!(Checkpoint::leaf_refs(&truncated.root).is_err());
    assert!(recover(&truncated).is_err());

    let other = GenerationId(NonZeroU64::new(2).unwrap());
    assert!(
        checkpoint
            .recover(TableId::new_v7(), GENERATION, target, [])
            .is_err()
    );
    assert!(checkpoint.recover(table, other, target, []).is_err());
    let remove = commit(&start, 2, 4, vec![Action::RemoveFiles(vec![id(1)])]);
    let gap = commit(&start, 3, 5, vec![Action::RemoveFiles(vec![id(2)])]);
    for (end, suffix) in [
        (CommitNumber::ZERO, vec![]),
        (remove.number, vec![]),
        (target, vec![&remove]),
        (gap.number, vec![&gap]),
        (remove.number, vec![&append, &remove]),
    ] {
        assert!(checkpoint.recover(table, GENERATION, end, suffix).is_err());
    }
}

#[test]
fn checkpoint_restores_a_thousand_leaves_and_an_inline_tail() {
    let start = genesis();
    let files: Vec<_> = (1..=3 * 1024 + 1).map(|i| file(i, 8)).collect();
    let append = commit(&start, 1, 8, vec![Action::AddFiles(files.clone())]);
    let checkpoint = start.apply(&append).unwrap().encode_checkpoint().unwrap();
    let refs = Checkpoint::leaf_refs(&checkpoint.root).unwrap();
    assert_eq!(refs.len(), 1024);
    assert_eq!(checkpoint.leaves.len(), refs.len());
    let restored = checkpoint
        .recover(append.table_id, GENERATION, append.number, [])
        .unwrap();
    assert_state(&restored, 1, 8, &files);
}

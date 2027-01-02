use brew_cellar::{
    Column, ColumnId, DataFile, FileSeq, FileSeqRange, GenerationId, PartitionField, PartitionSpec,
    PartitionTransform, SequenceNumber, SortField, SortOrder, TableId, TableMetadata,
    TableMetadataParts, TableSchema,
};
use brew_common::{BrewError, Field, LogicalType};
use std::num::NonZeroU64;

fn table() -> TableMetadata {
    // Replace a partition and sort source while retaining the old definitions.
    let schema = |id, name| TableSchema {
        id,
        columns: vec![Column {
            id: ColumnId::new(id),
            field: Field::new(name, LogicalType::Utf8, id == 2),
        }],
    };
    let spec = |id| PartitionSpec {
        id,
        fields: vec![PartitionField {
            source_id: ColumnId::new(id),
            transform: PartitionTransform::Identity,
        }],
    };
    let order = |id| SortOrder {
        id,
        fields: vec![SortField {
            source_id: ColumnId::new(id),
            descending: false,
            nulls_first: false,
        }],
    };
    TableMetadata::try_new(TableMetadataParts {
        table_id: TableId::new_v7(),
        format_version: 1,
        features: Default::default(),
        schemas: vec![schema(1, "region"), schema(2, "city")],
        current_schema_id: 2,
        last_column_id: ColumnId::new(2),
        primary_key: vec![],
        partition_specs: vec![spec(1), spec(2)],
        default_partition_spec_id: 2,
        sort_orders: vec![order(1), order(2)],
        default_sort_order_id: 2,
        ttl: None,
        properties: Default::default(),
    })
    .unwrap()
}

fn file() -> DataFile {
    DataFile {
        file_seq: FileSeq(NonZeroU64::MIN),
        generation_id: GenerationId(NonZeroU64::MIN),
        row_count: 1,
        byte_size: 1024,
        min_seq: SequenceNumber::new(3),
        max_seq: SequenceNumber::new(3),
        schema_id: 1,
        partition_spec_id: 1,
        sort_order_id: 1,
        partition: vec![Some(vec![])],
    }
}

#[test]
fn files_resolve_historical_layouts_and_preserve_null_tags() {
    let table = table();
    let mut entry = file();
    entry.validate(&table).unwrap();
    entry.partition.clear();
    assert!(entry.validate(&table).is_err());
    entry.partition.push(None);
    assert!(entry.validate(&table).is_err());
    entry.schema_id = 2;
    entry.partition_spec_id = 2;
    entry.sort_order_id = 2;
    entry.validate(&table).unwrap();
    // A known definition may still refer to a source absent from this file.
    for (schema, spec, order) in [
        (2, 1, 1),
        (1, 2, 1),
        (1, 1, 2),
        (99, 1, 1),
        (1, 99, 1),
        (1, 1, 99),
    ] {
        let mut bad = file();
        bad.schema_id = schema;
        bad.partition_spec_id = spec;
        bad.sort_order_id = order;
        assert!(bad.validate(&table).is_err(), "{bad:?}");
    }
}

#[test]
fn rejects_out_of_range_locators() {
    let table = table();
    let mut entry = file();
    entry.row_count = u64::from(u32::MAX) + 1;
    entry.validate(&table).unwrap();
    entry.row_count += 1;
    assert!(entry.validate(&table).is_err());
    entry.row_count = 0;
    assert!(entry.validate(&table).is_err());
    entry.row_count = 1;
    entry.byte_size = 0;
    assert!(entry.validate(&table).is_err());
    for min in [-1, 0, 4] {
        let mut bad = file();
        bad.min_seq = SequenceNumber::new(min);
        assert!(bad.validate(&table).is_err());
    }
}

#[test]
fn native_paths_are_stable_across_directory_boundaries() {
    for (id, expected) in [
        (1, "data/0000/0000000000000001.vortex"),
        (65535, "data/0000/000000000000ffff.vortex"),
        (65536, "data/0001/0000000000010000.vortex"),
        (u64::MAX, "data/ffffffffffff/ffffffffffffffff.vortex"),
    ] {
        assert_eq!(
            FileSeq(NonZeroU64::new(id).unwrap()).relative_path(),
            expected
        );
    }
}

fn complete<F: Future>(future: F) -> F::Output {
    use std::task::{Context, Poll, Waker};
    let Poll::Ready(output) = std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("expected synchronous test catalog");
    };
    output
}

#[test]
fn only_confirmed_advances_can_issue_numbers() {
    use std::future::ready;
    use std::sync::atomic::{AtomicU64, Ordering};

    let table_id = TableId::new_v7();
    let durable = AtomicU64::new(0);
    let advance = |id, old, new| {
        assert_eq!(id, table_id);
        durable
            .compare_exchange(old, new, Ordering::SeqCst, Ordering::SeqCst)
            .map(|_| ())
            .map_err(|_| BrewError::write_conflict("stale high-water mark"))
    };
    let reserve = |old| {
        complete(FileSeqRange::reserve(table_id, old, 4, |id, old, new| {
            ready(advance(id, old, new))
        }))
    };
    {
        let range = reserve(0).unwrap();
        assert_eq!(range.table_id(), table_id);
        assert_eq!(range.try_next(), Some(FileSeq(NonZeroU64::MIN)));
        // Simulate a crash with three unused numbers.
    }
    assert!(reserve(0).is_err());
    let lost = complete(FileSeqRange::reserve(
        table_id,
        4,
        4,
        |id, old, new| async move {
            advance(id, old, new)?;
            Err(BrewError::timeout("lost confirmation"))
        },
    ));
    assert!(lost.is_err());
    assert!(reserve(4).is_err());
    let next = reserve(durable.load(Ordering::SeqCst)).unwrap();
    assert_eq!(next.try_next().unwrap().0.get(), 9);
}

#[test]
fn concurrent_allocation_exhausts_without_wrapping() {
    use std::future::ready;
    let id = TableId::new_v7();
    for (old, count) in [(0, 0), (u64::MAX, 1), (u64::MAX - 1, 2)] {
        assert!(
            complete(FileSeqRange::reserve(id, old, count, |_, _, _| async {
                panic!("invalid range must not reach the catalog")
            }))
            .is_err()
        );
    }
    let start = u64::MAX - 4096;
    let range = complete(FileSeqRange::reserve(id, start, 4096, |_, old, new| {
        assert_eq!((old, new), (start, u64::MAX));
        ready(Ok(()))
    }))
    .unwrap();
    let barrier = std::sync::Barrier::new(8);
    let mut numbers = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    std::iter::from_fn(|| range.try_next().map(|id| id.0.get())).collect::<Vec<_>>()
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    numbers.sort_unstable();
    assert_eq!(numbers, (start + 1..=u64::MAX).collect::<Vec<_>>());
    assert!(range.try_next().is_none());
}

#[test]
fn cancelling_after_persistence_abandons_the_range() {
    use std::cell::Cell;
    use std::task::{Context, Waker};
    let durable = Cell::new(0);
    let id = TableId::new_v7();
    {
        let reservation = FileSeqRange::reserve(id, 0, 8, |_, _, new| {
            let durable = &durable;
            async move {
                durable.set(new);
                std::future::pending().await
            }
        });
        let mut reservation = std::pin::pin!(reservation);
        assert!(
            reservation
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    assert_eq!(durable.get(), 8);
    let restarted = complete(FileSeqRange::reserve(
        id,
        durable.get(),
        8,
        |_, old, new| {
            assert_eq!(durable.replace(new), old);
            std::future::ready(Ok(()))
        },
    ))
    .unwrap();
    assert_eq!(restarted.try_next().unwrap().0.get(), 9);
}

#[test]
fn out_of_order_ranges_survive_manifest_rewrites_and_scattered_removals() {
    use brew_cellar::ManifestRoot;
    use std::collections::BTreeSet;
    use std::num::NonZeroUsize;

    let metadata = table();
    let mut root = ManifestRoot::new(metadata.table_id(), NonZeroUsize::new(17).unwrap());
    let mut expected = BTreeSet::new();
    let mut snapshots = Vec::new();
    // Publish the upper half of each pair first. Clustering interleaves spec
    // versions, leaving overlapping file-number intervals across leaves.
    for step in 0..128_u64 {
        let base = (step ^ 1) * 13;
        let added = (base + 1..=base + 13)
            .map(|n| {
                let mut entry = file();
                entry.file_seq = FileSeq(NonZeroU64::new(n).unwrap());
                if n % 2 == 0 {
                    entry.schema_id = 2;
                    entry.partition_spec_id = 2;
                    entry.sort_order_id = 2;
                }
                entry
            })
            .collect::<Vec<_>>();
        let removed = expected
            .iter()
            .copied()
            .skip((step % 11) as usize)
            .step_by(41)
            .collect::<Vec<_>>();
        for id in &removed {
            assert!(expected.remove(id));
        }
        expected.extend(added.iter().map(|f| f.file_seq));
        root = root.with_changes(&metadata, added, &removed).unwrap();
        if step % 7 == 0 {
            snapshots.push((root.clone(), expected.clone()));
            root = root.recluster().unwrap();
        }
        assert_eq!(root.len(), expected.len());
        assert_eq!(
            root.files().map(|f| f.file_seq()).collect::<BTreeSet<_>>(),
            expected
        );
    }
    for (old, ids) in snapshots {
        assert_eq!(
            old.files().map(|f| f.file_seq()).collect::<BTreeSet<_>>(),
            ids
        );
    }
}

#[test]
fn snapshots_share_leaf_bytes_while_masks_keep_physical_positions() -> brew_common::BrewResult<()> {
    use brew_cellar::ManifestRoot;
    use std::{num::NonZeroUsize, sync::Arc};

    let metadata = table();
    let id = |n| FileSeq(NonZeroU64::new(n).unwrap());
    let files = (1..=67)
        .rev()
        .map(|n| DataFile {
            file_seq: id(n),
            schema_id: 2,
            partition_spec_id: 2,
            sort_order_id: 2,
            partition: vec![if n <= 7 { None } else { Some(vec![]) }],
            ..file()
        })
        .collect();
    let prior = ManifestRoot::new(metadata.table_id(), NonZeroUsize::new(66).unwrap())
        .with_changes(&metadata, files, &[])?;
    let before = prior.encode()?;
    let current = prior.with_changes(&metadata, vec![], &[id(1), id(8), id(64), id(65)])?;
    let after = current.encode()?;
    assert_ne!(before.root, after.root);
    assert!(Arc::ptr_eq(&before.leaves[0], &after.leaves[0]));
    let reader = brew_vortex::VortexReader::open(after.leaves[0].clone())?;
    assert_eq!(reader.row_count(), 66);
    assert_eq!(reader.schema().len(), 10);
    for row in [65, 63, 7, 64, 0, 6, 8] {
        let original = before.read_file(&metadata, 0, row)?.unwrap();
        assert_eq!(original.file_seq, id(row as u64 + 1));
        let live = !matches!(row, 0 | 7 | 63 | 64);
        assert_eq!(
            after.read_file(&metadata, 0, row)?,
            live.then_some(original)
        );
    }
    assert!(after.read_file(&metadata, 0, 66).is_err());
    assert!(after.read_file(&metadata, usize::MAX, 0).is_err());
    for tag in [None, Some(vec![]), Some(vec![0])] {
        let tags = [tag];
        assert_eq!(
            after.files_for_partition(&metadata, 2, &tags)?,
            current
                .files_for_partition(2, &tags)
                .map(|f| f.to_owned())
                .collect::<Vec<_>>()
        );
    }
    let restored = ManifestRoot::decode(&metadata, &after.root, &before.leaves)?;
    let owned = |root: &ManifestRoot| root.files().map(|f| f.to_owned()).collect::<Vec<_>>();
    assert_eq!(owned(&restored), owned(&current));
    let reencoded = restored.encode()?;
    assert_eq!(reencoded.root, after.root);
    assert!(Arc::ptr_eq(&before.leaves[0], &reencoded.leaves[0]));
    let compact = restored.recluster()?.encode()?;
    assert!(compact.leaves.is_empty());
    assert_eq!(
        owned(&ManifestRoot::decode(&metadata, &compact.root, &[])?),
        owned(&current)
    );
    assert_eq!(
        owned(&ManifestRoot::decode(
            &metadata,
            &before.root,
            &before.leaves
        )?),
        owned(&prior)
    );
    Ok(())
}

#[test]
fn pruning_skips_unrelated_leaf_payloads_but_restore_checks_every_leaf()
-> brew_common::BrewResult<()> {
    use brew_cellar::ManifestRoot;
    use std::{num::NonZeroUsize, sync::Arc};

    let metadata = table();
    let files = (1..=6)
        .map(|n| DataFile {
            file_seq: FileSeq(NonZeroU64::new(n).unwrap()),
            partition: vec![Some(vec![(n as u8 - 1) / 2])],
            ..file()
        })
        .collect();
    let root = ManifestRoot::new(metadata.table_id(), NonZeroUsize::new(2).unwrap()).with_changes(
        &metadata,
        files,
        &[],
    )?;
    let mut image = root.encode()?;
    assert!(ManifestRoot::decode(&table(), &image.root, &image.leaves).is_err());
    assert!(ManifestRoot::decode(&metadata, &image.root, &image.leaves[..2]).is_err());
    image.leaves.swap(0, 1);
    assert!(ManifestRoot::decode(&metadata, &image.root, &image.leaves).is_err());
    image.leaves.swap(0, 1);
    Arc::make_mut(&mut image.leaves[1])[4] ^= 1;
    assert_eq!(
        image
            .files_for_partition(&metadata, 1, &[Some(vec![0])])?
            .len(),
        2
    );
    assert_eq!(
        image.read_file(&metadata, 2, 1)?.unwrap().file_seq.0.get(),
        6
    );
    assert!(
        image
            .files_for_partition(&metadata, 1, &[Some(vec![1])])
            .is_err()
    );
    assert!(image.read_file(&metadata, 1, 0).is_err());
    assert!(ManifestRoot::decode(&metadata, &image.root, &image.leaves).is_err());
    Ok(())
}

#[test]
fn partition_spans_chunks_and_inline_tail_after_restore() -> brew_common::BrewResult<()> {
    use brew_cellar::ManifestRoot;
    use brew_vector::VECTOR_SIZE;
    use std::{num::NonZeroUsize, sync::Arc};

    let metadata = table();
    let capacity = VECTOR_SIZE + 5;
    let tag = [Some(vec![42; 48])];
    // A historical file and a NULL precede a run spanning both chunks and the tail.
    let mut files = vec![file()];
    for i in 1..=capacity {
        files.push(DataFile {
            file_seq: FileSeq(NonZeroU64::new(i as u64 + 1).unwrap()),
            schema_id: 2,
            partition_spec_id: 2,
            sort_order_id: 2,
            partition: if i == 1 { vec![None] } else { tag.to_vec() },
            byte_size: 1000 + i as u64,
            ..file()
        });
    }
    let root = ManifestRoot::new(metadata.table_id(), NonZeroUsize::new(capacity).unwrap())
        .with_changes(&metadata, files.iter().rev().cloned().collect(), &[])?;
    let image = root.encode()?;
    let restored = ManifestRoot::decode(&metadata, &image.root, &image.leaves)?;
    let removed = [
        files[1].file_seq,
        files[VECTOR_SIZE - 1].file_seq,
        files[VECTOR_SIZE].file_seq,
    ];
    let changed = restored.with_changes(&metadata, vec![], &removed)?;
    let masked = changed.encode()?;
    assert!(Arc::ptr_eq(&image.leaves[0], &masked.leaves[0]));
    let decoded = ManifestRoot::decode(&metadata, &masked.root, &masked.leaves)?;
    // The only NULL is masked. A stricter schema must still reject its physical row.
    let mut required = metadata.parts().clone();
    required.schemas[1].columns[0].field.nullable = false;
    let required = TableMetadata::try_new(required)?;
    assert!(ManifestRoot::decode(&required, &masked.root, &masked.leaves).is_err());
    for state in [&root, &restored] {
        assert_eq!(state.files_for_partition(2, &[None]).count(), 1);
        assert_eq!(state.len(), files.len());
        for (actual, expected) in state.files().zip(&files) {
            assert_eq!(actual.to_owned(), *expected);
        }
    }
    for state in [&changed, &decoded] {
        assert_eq!(state.len(), files.len() - removed.len());
        assert_eq!(
            state
                .files_for_partition(1, &[Some(vec![])])
                .next()
                .unwrap()
                .to_owned(),
            files[0]
        );
        assert_eq!(state.files_for_partition(2, &[None]).count(), 0);
        let mut rows = state.files_for_partition(2, &tag);
        for expected in files[2..].iter().filter(|f| !removed.contains(&f.file_seq)) {
            let row = rows.next().unwrap();
            assert_eq!(row.file_seq(), expected.file_seq);
            assert_eq!(row.byte_size(), expected.byte_size);
            assert!(row.partition().eq(tag.iter().map(Option::as_deref)));
        }
        assert!(rows.next().is_none());
    }
    Ok(())
}

#[test]
fn failed_recluster_preserves_live_rows_and_masks() -> brew_common::BrewResult<()> {
    use brew_cellar::ManifestRoot;
    use std::num::NonZeroUsize;

    let metadata = table();
    let id = |n| FileSeq(NonZeroU64::new(n).unwrap());
    let mut root = ManifestRoot::new(metadata.table_id(), NonZeroUsize::new(3).unwrap());
    // Each leaf fits separately. Sorting live rows brings both 8 MiB tags
    // together, exceeding 16 MiB once component charges are included.
    for first in [1, 4] {
        let files = [vec![0], vec![1; 8 << 20], vec![2]]
            .into_iter()
            .enumerate()
            .map(|(i, tag)| DataFile {
                file_seq: id(first + i as u64),
                partition: vec![Some(tag)],
                ..file()
            })
            .collect();
        root = root.with_changes(&metadata, files, &[])?;
    }
    let masked = root.with_changes(&metadata, vec![], &[id(1), id(4)])?;
    assert!(masked.recluster().is_err());
    assert_eq!(masked.len(), 4);
    assert!(
        masked
            .files()
            .map(|f| f.file_seq())
            .eq([2, 3, 5, 6].map(id))
    );
    let zero = [Some(vec![0])];
    assert_eq!(masked.files_for_partition(1, &zero).count(), 0);
    assert_eq!(root.files_for_partition(1, &zero).count(), 2);
    Ok(())
}

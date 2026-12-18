use brew_common::{Field, LogicalType, Value};
use brew_vector::{Chunk, Vector};

use brew_storage::engine::TableStorage;
use brew_storage::points::{Point, Reach};

use brew_storage::key_set::{KeySpec, null_in};

use brew_storage_cask::CaskTable;

/// A null in a `NOT NULL` column carries the row and the fields a PostgreSQL session sends,
/// with each value as PostgreSQL writes it.
#[test]
fn a_refused_null_names_its_row() {
    let row = [Value::Integer(3), Value::Boolean(true), Value::Null, Value::Double(3.0)];
    let error = null_in("main", "n", "t", &row);
    assert_eq!(error.reported_state().as_str(), "23502");
    let fields = error.fields().expect("fields were set");
    assert_eq!(fields.detail.as_deref(), Some("Failing row contains (3, t, null, 3)."));
    assert_eq!(fields.schema.as_deref(), Some("main"));
    assert_eq!(fields.table.as_deref(), Some("n"));
    assert_eq!(fields.column.as_deref(), Some("t"));
    assert_eq!(error.to_string(), "Constraint Error: NOT NULL constraint failed: n.t");
}

/// A key column of the tests below, with the value each row number gives it.
type KeyColumn = (LogicalType, fn(i64) -> Value);

fn hits() -> CaskTable {
    CaskTable::new(
        "memory",
        "main",
        "hits",
        vec![
            Field::new("UserID", LogicalType::BigInt),
            Field::new("SearchPhrase", LogicalType::Varchar),
        ],
    )
    .expect("two columns with different names")
}

#[test]
fn a_column_is_found_however_it_is_spelled() {
    let table = hits();
    assert_eq!(table.column_index("userid"), Some(0));
    assert_eq!(table.column_index("SEARCHPHRASE"), Some(1));
    assert_eq!(table.column_index("nope"), None);
}

#[test]
fn a_new_table_is_empty_and_typed() {
    let mut table = hits();
    assert!(table.rows().is_empty());
    assert_eq!(table.rows().types(), table.types());
    table
        .rows_mut()
        .append_rows(&[vec![Value::BigInt(1), Value::Varchar("a".to_string())]])
        .expect("a row of the table's own types");
    assert_eq!(table.rows().len(), 1);
}

/// A table whose first column refuses nulls and whose second does not.
fn required() -> CaskTable {
    CaskTable::new(
        "memory",
        "main",
        "hits",
        vec![
            Field::required("UserID", LogicalType::BigInt),
            Field::new("SearchPhrase", LogicalType::Varchar),
        ],
    )
    .expect("two columns with different names")
}

#[test]
fn a_null_in_a_not_null_column_is_refused() {
    let mut table = required();
    let error = table
        .append_rows(&[vec![Value::Null, Value::Varchar("a".to_string())]])
        .expect_err("a null in UserID");
    assert_eq!(error.message(), "NOT NULL constraint failed: hits.UserID");
    assert!(table.rows().is_empty(), "the row was kept anyway");
}

#[test]
fn a_null_in_a_column_that_allows_them_is_kept() {
    let mut table = required();
    table.append_rows(&[vec![Value::BigInt(7), Value::Null]]).expect("a null in SearchPhrase");
    assert_eq!(table.rows().len(), 1);
}

#[test]
fn a_chunk_is_checked_through_its_mask() {
    let mut table = required();
    let phrase = Vector::constant(LogicalType::Varchar, Value::Varchar("a".to_string()), 2);
    let good = Chunk::new(vec![
        Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1), Value::BigInt(2)])
            .expect("two ids"),
        phrase.clone(),
    ])
    .expect("two columns of two rows");
    table.append(good).expect("no nulls anywhere");
    let bad = Chunk::new(vec![
        Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1), Value::Null])
            .expect("an id and a null"),
        phrase,
    ])
    .expect("two columns of two rows");
    let error = table.append(bad).expect_err("a null in UserID");
    assert_eq!(error.message(), "NOT NULL constraint failed: hits.UserID");
    assert_eq!(table.rows().len(), 2, "the bad chunk was kept anyway");
}

#[test]
fn a_null_hiding_in_a_constant_is_found() {
    let mut table = required();
    let chunk = Chunk::new(vec![
        Vector::constant(LogicalType::BigInt, Value::Null, 4),
        Vector::constant(LogicalType::Varchar, Value::Varchar("a".to_string()), 4),
    ])
    .expect("two columns of four rows");
    let error = table.append(chunk).expect_err("a constant null in UserID");
    assert_eq!(error.message(), "NOT NULL constraint failed: hits.UserID");
}

#[test]
fn a_null_behind_a_dictionary_code_is_found() {
    let mut table = required();
    let values = Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1), Value::Null])
        .expect("an id and a null");
    let phrase = Vector::constant(LogicalType::Varchar, Value::Varchar("a".to_string()), 3);
    let good = Chunk::new(vec![
        Vector::dictionary(vec![0, 0, 0], values.clone()).expect("three rows"),
        phrase.clone(),
    ])
    .expect("two columns of three rows");
    table.append(good).expect("no row points at the null");
    let bad =
        Chunk::new(vec![Vector::dictionary(vec![0, 1, 0], values).expect("three rows"), phrase])
            .expect("two columns of three rows");
    let error = table.append(bad).expect_err("a null in UserID through its code");
    assert_eq!(error.message(), "NOT NULL constraint failed: hits.UserID");
    assert_eq!(table.rows().len(), 3, "the bad chunk was kept anyway");
}

/// Whether the table finds a row by its key, after a lookup has built where its keys are.
fn finds(table: &CaskTable, key: Value) -> bool {
    match table.point(&[0], &[key], &[0, 1]).expect("readable rows") {
        Some(Point::Found(_)) => true,
        Some(Point::Absent) => false,
        None => panic!("a table keyed on its first column looks rows up by it"),
    }
}

/// Rows taken out of a keyed table in memory by number leave every read and the keys, in a
/// copy that shares its keys with the original, whose rows and keys stay as they were. A key
/// taken out can be added again, and a delete of most of the rows builds the rest again.
#[test]
fn rows_taken_out_by_number_leave_the_reads_and_the_keys() {
    let keys: [KeyColumn; 2] = [
        (LogicalType::BigInt, Value::BigInt),
        (LogicalType::Varchar, |at| Value::Varchar(format!("user{at}"))),
    ];
    let read = |table: &CaskTable| {
        let rows = table.rows();
        let mut keys = Vec::new();
        for at in 0..rows.chunk_count() {
            let chunk = rows.read(at, &[0]).expect("a part");
            let column = chunk.column(0).expect("one column");
            let indices = (0..chunk.len()).collect::<Vec<_>>();
            keys.extend(column.try_values_visited(&indices).expect("read the stored keys"));
        }
        keys
    };
    for (ty, key) in keys {
        let mut table = CaskTable::new(
            "memory",
            "main",
            "t",
            vec![Field::new("k", ty), Field::new("v", LogicalType::Varchar)],
        )
        .expect("two columns");
        let cols = table.columns().to_vec();
        table
            .set_guards(cols, vec![KeySpec { columns: vec![0], primary: true }], Vec::new())
            .expect("an empty table");
        let rows = |from: i64, to: i64| {
            (from..to).map(|at| vec![key(at), Value::Varchar(format!("v{at}"))]).collect::<Vec<_>>()
        };
        let keyed = |model: &[i64]| model.iter().map(|&at| key(at)).collect::<Vec<_>>();
        table.append_rows(&rows(0, 5000)).expect("new keys");
        assert!(finds(&table, key(10)));
        let mut copy = table.clone();
        let frame = copy.frame();
        let numbers = [3, 10, 2047, 2048, 4999];
        copy.remove_rows(&numbers, 1).expect("rows of the table");
        assert_ne!(copy.frame(), frame);
        let mut model =
            (0..5000).filter(|at| !numbers.contains(&(*at as u64))).collect::<Vec<i64>>();
        assert_eq!(read(&copy), keyed(&model));
        assert!(!finds(&copy, key(10)) && finds(&copy, key(11)) && finds(&copy, key(4998)));
        assert_eq!(read(&table).len(), 5000);
        assert!(finds(&table, key(10)));
        copy.append_rows(&rows(10, 11)).expect("a key taken out");
        assert!(copy.append_rows(&rows(11, 12)).is_err());
        assert!(table.append_rows(&rows(10, 11)).is_err());
        model.push(10);
        assert!(finds(&copy, key(10)));
        // Out of the rows appended since as well.
        let last = copy.rows().len() as u64 - 1;
        copy.remove_rows(&[0, last], 1).expect("rows of the table");
        model.remove(0);
        model.pop();
        assert_eq!(read(&copy), keyed(&model));
        copy.append_rows(&rows(10, 11)).expect("taken out again");
        model.push(10);
        drop(table);
        copy.settle_keys();
        assert!(copy.append_rows(&rows(10, 11)).is_err());
        // Most of the rows, which builds the ones that stay again.
        let numbers = (0..model.len() as u64).filter(|at| at % 3 != 0).collect::<Vec<_>>();
        copy.remove_rows(&numbers, 1).expect("rows of the table");
        let model = model.iter().step_by(3).copied().collect::<Vec<_>>();
        assert_eq!(read(&copy), keyed(&model));
        assert!(copy.append_rows(&rows(model[1], model[1] + 1)).is_err());
        let free = (0..5000).find(|at| !model.contains(at)).expect("a key taken out");
        copy.append_rows(&rows(free, free + 1)).expect("a key taken out");
    }
}

/// A copy of a table that appends rows notes their keys in a level of its own and leaves the
/// original's alone: each finds its own rows and only its own, and the levels settle into one
/// once the original is gone.
#[test]
fn a_copy_notes_the_keys_it_appends_apart_from_the_original() {
    let keys: [KeyColumn; 2] = [
        (LogicalType::BigInt, Value::BigInt),
        (LogicalType::Varchar, |at| Value::Varchar(format!("user{at}"))),
    ];
    for (ty, key) in keys {
        let mut table = CaskTable::new(
            "memory",
            "main",
            "t",
            vec![Field::new("k", ty), Field::new("v", LogicalType::Varchar)],
        )
        .expect("two columns");
        let cols = table.columns().to_vec();
        table
            .set_guards(cols, vec![KeySpec { columns: vec![0], primary: true }], Vec::new())
            .expect("an empty table");
        let rows = |from: i64, to: i64| {
            (from..to).map(|at| vec![key(at), Value::Varchar(format!("v{at}"))]).collect::<Vec<_>>()
        };
        table.append_rows(&rows(0, 5000)).expect("new keys");
        assert!(finds(&table, key(10)));
        let mut copy = table.clone();
        for from in (5000..8000).step_by(500) {
            copy.append_rows(&rows(from, from + 500)).expect("new keys");
            assert!(finds(&copy, key(from + 499)) && finds(&copy, key(10)));
        }
        assert!(finds(&table, key(10)) && !finds(&table, key(5500)));
        assert!(finds(&copy, key(5500)) && !finds(&copy, key(9000)));
        drop(table);
        copy.settle_keys();
        for at in [0, 4999, 5000, 7999] {
            assert!(finds(&copy, key(at)), "key {at} after settling");
        }
        assert!(!finds(&copy, key(8000)));
        copy.append_rows(&rows(8000, 8100)).expect("new keys");
        assert!(finds(&copy, key(8050)) && finds(&copy, key(3)));
    }
}

/// A copy of a table that appends rows keeps the keys in order beside the original's: a read
/// of a range on either gives its own keys in order, from either end, after appends of many
/// rows and of one, and after the copy settles.
#[test]
fn a_copy_reads_a_range_of_the_keys_it_appends_beside_the_original() {
    let keys: [KeyColumn; 2] = [
        (LogicalType::BigInt, Value::BigInt),
        (LogicalType::Varchar, |at| Value::Varchar(format!("user{at}"))),
    ];
    let order = |left: &Value, right: &Value| match (left, right) {
        (Value::BigInt(left), Value::BigInt(right)) => left.cmp(right),
        (Value::Varchar(left), Value::Varchar(right)) => left.cmp(right),
        _ => panic!("keys of one type"),
    };
    for (ty, key) in keys {
        let mut table = CaskTable::new(
            "memory",
            "main",
            "t",
            vec![Field::new("k", ty), Field::new("v", LogicalType::Varchar)],
        )
        .expect("two columns");
        let cols = table.columns().to_vec();
        table
            .set_guards(cols, vec![KeySpec { columns: vec![0], primary: true }], Vec::new())
            .expect("an empty table");
        // Keys out of order, so that no append adds only keys after every key there is.
        let scattered = |at: i64| key(at * 7919 % 10_007);
        let rows = |from: i64, to: i64| {
            (from..to)
                .map(|at| vec![scattered(at), Value::Varchar(format!("v{at}"))])
                .collect::<Vec<_>>()
        };
        let check = |table: &CaskTable, count: i64| {
            let mut all: Vec<Value> = (0..count).map(scattered).collect();
            all.sort_by(order);
            for (bound, descending) in [(key(0), false), (key(5003), false), (key(5003), true)] {
                let reach = if descending { Reach::AtMost } else { Reach::AtLeast };
                let chunks = table
                    .range(0, (reach, &bound), descending, 20, &[0])
                    .expect("readable rows")
                    .expect("a range by the key");
                let read: Vec<Value> = chunks
                    .iter()
                    .map(|chunk| chunk.column(0).expect("one column").value_at(0))
                    .collect();
                let mut expected: Vec<Value> = if descending {
                    all.iter().rev().filter(|at| order(at, &bound).is_le()).cloned().collect()
                } else {
                    all.iter().filter(|at| order(at, &bound).is_ge()).cloned().collect()
                };
                expected.truncate(20);
                assert_eq!(read, expected, "{count} rows from {bound:?}, descending {descending}");
            }
        };
        table.append_rows(&rows(0, 3000)).expect("new keys");
        check(&table, 3000);
        let mut copy = table.clone();
        for from in (3000..6000).step_by(250) {
            copy.append_rows(&rows(from, from + 250)).expect("new keys");
            check(&copy, from + 250);
        }
        for at in 6000..6040 {
            copy.append_rows(&rows(at, at + 1)).expect("a new key");
        }
        check(&copy, 6040);
        check(&table, 3000);
        drop(table);
        copy.settle_keys();
        check(&copy, 6040);
        copy.append_rows(&rows(6040, 6100)).expect("new keys");
        check(&copy, 6100);
    }
}

#[test]
fn failed_batch_keeps_point_lookups_and_releases_new_keys() -> brew_common::Result<()> {
    let mut table = hits();
    table.set_guards(
        table.columns().to_vec(),
        vec![KeySpec { columns: vec![0], primary: true }],
        Vec::new(),
    )?;
    let row = |id| vec![Value::BigInt(id), Value::Varchar(format!("value{id}"))];
    let point = |table: &CaskTable, id| table.point(&[0], &[Value::BigInt(id)], &[1]);
    table.append_row(&row(1))?;
    assert!(matches!(point(&table, 1)?, Some(Point::Found(_))));
    let old = table.clone();
    // Both keys are new. The second payload has the wrong type, so storage
    // rejects the batch after the key and point lookup checks.
    let valid = Chunk::new(vec![
        Vector::sequence(2, 1, 1),
        Vector::constant(LogicalType::Varchar, Value::Varchar("value2".into()), 1),
    ])?;
    let invalid = Chunk::new(vec![Vector::sequence(3, 1, 1), Vector::sequence(4, 1, 1)])?;
    let error = table.append_all(vec![valid, invalid], 1).unwrap_err();
    assert!(error.message().contains("column 1"), "{error}");
    assert_eq!(table.rows().len(), 1);
    assert_eq!(table.revision(), old.revision());
    assert!(matches!(point(&table, 1)?, Some(Point::Found(_))));
    assert!(matches!(point(&table, 2)?, Some(Point::Absent)));
    table.append_rows(&[row(2), row(3)])?;
    assert!(table.append_row(&row(2)).is_err());
    assert_eq!(table.rows().len(), 3);
    for id in 2..=3 {
        let Some(Point::Found(chunk)) = point(&table, id)? else { panic!("missing {id}") };
        assert_eq!(chunk.value_at(0, 0), row(id)[1]);
        assert!(matches!(point(&old, id)?, Some(Point::Absent)));
    }
    Ok(())
}

#[test]
fn cask_table_exposes_table_storage_as_any_and_point_lookup() {
    let mut table = CaskTable::new(
        "memory",
        "main",
        "items",
        vec![Field::new("id", LogicalType::BigInt), Field::new("name", LogicalType::Varchar)],
    )
    .expect("valid columns");
    let cols = table.columns().to_vec();
    table
        .set_guards(cols, vec![KeySpec { columns: vec![0], primary: true }], Vec::new())
        .expect("valid guard");
    table
        .append_rows(&[
            vec![Value::BigInt(1), Value::Varchar("alpha".into())],
            vec![Value::BigInt(2), Value::Varchar("beta".into())],
        ])
        .expect("append");

    let storage: &dyn TableStorage = &table;
    assert_eq!(storage.backend_name(), "memory");
    assert_eq!(storage.catalog_name(), "memory");
    assert_eq!(storage.schema_name(), "main");
    assert_eq!(storage.table_name(), "items");
    assert!(storage.as_any().downcast_ref::<CaskTable>().is_some());

    let lookup = storage.point_lookup().expect("point lookup capability");
    let found = lookup.point(&[0], &[Value::BigInt(2)], &[1]).expect("point").expect("supported");
    match found {
        Point::Found(chunk) => assert_eq!(chunk.value_at(0, 0), Value::Varchar("beta".into())),
        Point::Absent => panic!("expected row 2"),
    }
}

#[test]
fn row_storage_mut_clone_cow_and_store_factories_work_via_traits() {
    use std::sync::Arc;

    use brew_storage::MemoryTable;
    use brew_storage::persisted::{Constraints, PersistedDatabaseStore};

    use brew_storage_cask::CaskStore;

    let store: &dyn PersistedDatabaseStore = &CaskStore::new();
    let cols =
        vec![Field::new("id", LogicalType::BigInt), Field::new("name", LogicalType::Varchar)];
    let mut table_arc =
        store.create_table("memory", "main", "items", cols.clone()).expect("create");

    {
        let tbl = Arc::get_mut(&mut table_arc)
            .expect("sole owner")
            .row_storage_mut()
            .expect("RowStorageMut");
        tbl.set_guards(
            cols.clone(),
            vec![KeySpec { columns: vec![0], primary: true }],
            vec![vec![1]],
        )
        .expect("guards");
        tbl.append_row(&[Value::BigInt(1), Value::Varchar("a".into())]).expect("row 1");
        tbl.touch(10);
        assert_eq!(tbl.revision(), 10);
        assert_eq!(tbl.guards().len(), 1);
        assert_eq!(tbl.non_unique_indexes(), &[vec![1]]);
        assert!(tbl.finds_by(&[0]));
        assert!(tbl.ranges_by(0));
        assert!(tbl.reads_front(&[1], None));
        assert!(tbl.declared_is_stored(&cols, &Constraints::default()));
    }

    // Simulate snapshot sharing + COW clone via TableStorage::clone_storage
    let snapshot = Arc::clone(&table_arc);
    assert!(Arc::get_mut(&mut table_arc).is_none());
    table_arc = table_arc.clone_storage().expect("clone_storage");
    {
        let committed = Arc::get_mut(&mut table_arc)
            .expect("sole owner after clone")
            .row_storage_mut()
            .expect("RowStorageMut");
        committed.append_row(&[Value::BigInt(2), Value::Varchar("b".into())]).expect("row 2");
        committed.touch_rows(11);

        let before = snapshot.row_storage().expect("RowStorage");
        let dup_chunk = Chunk::new(vec![
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(2)]).expect("id"),
            Vector::from_values(LogicalType::Varchar, &[Value::Varchar("dup".into())]).expect("n"),
        ])
        .expect("chunk");
        assert!(committed.refuse_keys_since(before, &[dup_chunk]).is_err());

        let old_chunk = Chunk::new(vec![
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1)]).expect("id"),
            Vector::from_values(LogicalType::Varchar, &[Value::Varchar("old".into())]).expect("n"),
        ])
        .expect("chunk");
        committed.refuse_keys_since(before, &[old_chunk]).expect("key existed in snapshot");
    }

    // table_from_rows factory
    let mut mem = MemoryTable::new(vec![LogicalType::BigInt, LogicalType::Varchar]);
    mem.append_row(&[Value::BigInt(9), Value::Varchar("z".into())]).expect("append");
    let from_rows =
        store.table_from_rows("memory", "main", "seeded", cols, mem).expect("table_from_rows");
    assert_eq!(from_rows.row_storage().expect("RowStorage").rows().len(), 1);
}

#[test]
fn a_transient_external_key_error_preserves_the_indexes() -> brew_common::Result<()> {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct Key {
        reads: AtomicUsize,
        fail: usize,
    }

    impl brew_vector::TextSource for Key {
        fn len(&self) -> usize {
            1
        }

        fn bytes_at(&self, index: usize) -> brew_common::Result<Option<&[u8]>> {
            if index != 0 {
                return Ok(None);
            }
            if self.reads.fetch_add(1, Ordering::Relaxed) == self.fail {
                return Err(brew_common::Error::internal("external key read failed"));
            }
            Ok(Some(b"new"))
        }

        fn footprint(&self) -> usize {
            0
        }
    }

    let old_key = Value::Varchar("old".into());
    let new_key = Value::Varchar("new".into());
    // Each read can fail independently. A later success must not hide
    // an earlier error in the key set, point or prefix index, or append buffer.
    for fail in 0..=5 {
        let mut table = CaskTable::new(
            "memory",
            "main",
            "t",
            vec![Field::required("k", LogicalType::Varchar)],
        )?;
        table.set_guards(
            table.columns().to_vec(),
            vec![KeySpec { columns: vec![0], primary: true }],
            vec![],
        )?;
        table.append_row(std::slice::from_ref(&old_key))?;
        let point =
            |table: &CaskTable, key: &Value| table.point(&[0], std::slice::from_ref(key), &[0]);
        let prefix = |table: &CaskTable| -> brew_common::Result<usize> {
            let rows =
                table.prefix((&[0], std::slice::from_ref(&new_key)), None, None, (10, 10), &[0])?;
            Ok(rows.expect("a text key supports prefix lookup").iter().map(Chunk::len).sum())
        };
        assert!(matches!(point(&table, &old_key)?, Some(Point::Found(_))));
        assert_eq!(prefix(&table)?, 0);
        let old = table.clone();
        let source = Arc::new(Key { reads: AtomicUsize::new(0), fail });
        let column = Vector::external_text(LogicalType::Varchar, source.clone())?;
        let key = Vector::gathered(Arc::new(column), Arc::new(vec![0]))?;
        let result = table.append_all(vec![Chunk::new(vec![key])?], 1);
        if source.reads.load(Ordering::Relaxed) > fail {
            assert_eq!(result.unwrap_err().message(), "external key read failed");
            assert_eq!(table.rows().len(), 1);
            assert_eq!(table.revision(), old.revision());
            assert!(matches!(point(&table, &old_key)?, Some(Point::Found(_))));
            assert!(matches!(point(&table, &new_key)?, Some(Point::Absent)));
            assert_eq!(prefix(&table)?, 0);
            table.append_row(std::slice::from_ref(&new_key))?;
        } else {
            result?;
        }
        assert!(table.append_row(std::slice::from_ref(&new_key)).is_err());
        assert_eq!(table.rows().len(), 2);
        assert!(matches!(point(&table, &new_key)?, Some(Point::Found(_))));
        assert_eq!(prefix(&table)?, 1);
        assert_eq!(old.rows().len(), 1);
        assert_eq!(prefix(&old)?, 0);
        assert!(matches!(point(&old, &new_key)?, Some(Point::Absent)));
    }
    Ok(())
}

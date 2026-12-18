//! The same batch must have the same integrity and visibility at every public input.
use brew::{Database, Value};

#[derive(Debug, Clone, Copy)]
enum Input {
    Sql,
    Rows,
    Appender,
    Load,
}

fn write(db: &Database, input: Input, last: [i32; 3]) -> brew::Result<()> {
    let first = [10, 1, 2];
    let values = [first, last].map(|row| row.map(Value::Integer).to_vec());
    match input {
        Input::Sql => {
            let [id, pid, qty] = last;
            db.execute(&format!("INSERT INTO child VALUES (10,1,2), ({id},{pid},{qty})"))?;
            Ok(())
        }
        Input::Rows => db.append("child", &values),
        Input::Appender => {
            let mut app = db.appender("child")?;
            for row in values {
                app.append_row(row)?;
            }
            app.flush()
        }
        Input::Load => {
            let con = db.connect();
            let target = con.load_target(&["child"])?;
            let columns =
                (0..3).map(|c| values.iter().map(|row| row[c].clone()).collect()).collect();
            con.load(&target, &[0, 1, 2], columns, 2)
        }
    }
}

fn rejects(input: Input) {
    for last in [[11, 1, 0], [11, 9, 2], [10, 1, 3]] {
        let db = Database::new();
        db.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)").unwrap();
        db.execute("INSERT INTO parent VALUES (1)").unwrap();
        db.execute("CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id), qty INTEGER NOT NULL CHECK(qty > 0))").unwrap();
        let result = write(&db, input, last);
        assert!(result.is_err(), "{input:?} accepted {last:?}");
        assert_eq!(db.value("SELECT count(*) FROM child").unwrap(), Value::BigInt(0));
        write(&db, input, [11, 1, 2]).expect("no stale index after a rejected batch");
        assert_eq!(db.value("SELECT count(*) FROM child").unwrap(), Value::BigInt(2));
    }
}

#[test]
fn sql_constraints() {
    rejects(Input::Sql);
}
#[test]
fn row_constraints() {
    rejects(Input::Rows);
}
#[test]
fn appender_constraints() {
    rejects(Input::Appender);
}
#[test]
fn load_constraints() {
    rejects(Input::Load);
}

#[test]
fn a_bad_list_element_in_the_last_vector_does_not_publish_earlier_rows() -> brew::Result<()> {
    use brew::LogicalType;
    use brew_vector::VECTOR_SIZE;

    let db = Database::new();
    db.execute("CREATE TABLE dst(xs INTEGER[])")?;
    db.execute("INSERT INTO dst VALUES ([7])")?;
    let reader = db.connect();
    reader.execute("BEGIN")?;
    assert_eq!(reader.value("SELECT count(*) FROM dst")?, Value::BigInt(1));
    // A typed list can carry a value that fails conversion only when its child is built.
    let list = |element| Value::List { element: LogicalType::Integer, values: vec![element] };
    let mut rows = vec![vec![list(Value::Integer(2))]; VECTOR_SIZE];
    rows.push(vec![list(Value::Varchar("bad".into()))]);
    let error = db.append("dst", &rows).unwrap_err();
    assert_eq!(db.table_len("dst")?, 1, "{error}");
    assert_eq!(db.value("SELECT xs FROM dst")?, list(Value::Integer(7)));
    rows.pop();
    db.append("dst", &rows)?;
    assert_eq!(db.table_len("dst")?, VECTOR_SIZE + 1);
    assert_eq!(reader.value("SELECT count(*) FROM dst")?, Value::BigInt(1));
    reader.execute("ROLLBACK")?;
    assert_eq!(
        reader.value("SELECT count(*) FROM dst")?,
        Value::BigInt(i64::try_from(VECTOR_SIZE + 1).unwrap())
    );
    Ok(())
}

#[test]
fn registered_memory_storage_only_publishes_complete_inserts_and_flushes() -> brew::Result<()> {
    use brew::{Field, LogicalType};
    use brew_catalog::QualifiedName;
    use brew_storage::engine::TableStorage;
    use brew_storage::memory_engine::MemoryTableStorage;
    use brew_vector::VECTOR_SIZE;
    use std::sync::Arc;

    let db = Database::new();
    let table = Arc::new(MemoryTableStorage::new(vec![Field::new(
        "xs",
        LogicalType::list(LogicalType::Integer),
    )]));
    db.register_table_storage(QualifiedName::new("memory", "main", "dst"), table.clone())?;
    db.execute("INSERT INTO dst SELECT [i::INTEGER] FROM range(10000) r(i)")?;
    assert_eq!(table.revision(), 1);
    let error = db.execute(
        "INSERT INTO dst SELECT [(CASE WHEN i = 9999 THEN 300 ELSE i % 10 END)::TINYINT::INTEGER] \
         FROM range(10000) r(i)",
    ).unwrap_err();
    assert!(error.to_string().contains("out of range"), "{error}");
    assert_eq!(db.table_len("dst")?, 10000);
    assert_eq!(table.revision(), 1);

    let list = |element| Value::List { element: LogicalType::Integer, values: vec![element] };
    let before = db.memory().used();
    let mut app = db.appender("dst")?;
    for row in std::iter::repeat_n([list(Value::Integer(1))], VECTOR_SIZE) {
        app.append_row(row)?;
    }
    app.append_row([list(Value::Varchar("bad".into()))])?;
    assert!(db.memory().used() > before);
    let error = app.close().unwrap_err();
    assert!(error.to_string().contains("bad"), "{error}");
    assert_eq!(db.memory().used(), before);
    assert_eq!(db.table_len("dst")?, 10000);
    assert_eq!(table.revision(), 1);

    let mut app = db.appender("dst")?;
    for row in std::iter::repeat_n([list(Value::Integer(2))], VECTOR_SIZE + 1) {
        app.append_row(row)?;
    }
    app.close()?;
    assert_eq!(db.memory().used(), before);
    assert_eq!(db.table_len("dst")?, 10000 + VECTOR_SIZE + 1);
    assert_eq!(table.revision(), 2);
    Ok(())
}

#[test]
fn flush_does_not_retarget_a_recreated_table() {
    let db = Database::new();
    db.execute("CREATE TABLE t(i INT)").unwrap();
    let mut a = db.appender("t").unwrap();
    a.append_row([Value::Integer(1)]).unwrap();
    db.execute("DROP TABLE t").unwrap();
    db.execute("CREATE TABLE t(i INT)").unwrap();
    assert!(a.flush().is_err());
    drop(a);
    assert_eq!(db.value("SELECT count(*) FROM t").unwrap(), Value::BigInt(0));
}

#[test]
fn end_row_is_the_only_row_boundary() {
    let db = Database::new();
    db.execute("CREATE TABLE t(i INT, j INT)").unwrap();
    let mut a = db.appender("t").unwrap();
    a.append_row([Value::Integer(1), Value::Integer(2)]).unwrap();
    a.append(Value::Integer(3)).unwrap();
    a.flush().unwrap();
    a.append(Value::Integer(4)).unwrap();
    a.flush().unwrap();
    assert_eq!(db.value("SELECT count(*) FROM t").unwrap(), Value::BigInt(1));
    a.end_row().unwrap();
    a.close().unwrap();
    assert_eq!(db.value("SELECT count(*) FROM t").unwrap(), Value::BigInt(2));
}
#[test]
fn flushing_a_partial_row_keeps_nulls_long_strings_and_lists() {
    let db = Database::new();
    db.execute("create table t(s varchar, xs int[], n int, id int)").unwrap();
    let mut app = db.appender("t").unwrap();
    for i in 0..65 {
        let n = if i == 64 { Value::Null } else { Value::Integer(i) };
        app.append_row([
            Value::Varchar(format!("prefix value {i}")),
            Value::Null,
            n,
            Value::Integer(i),
        ])
        .unwrap();
    }
    let text = Value::Varchar("a long value in the next batch".into());
    let list = Value::List {
        element: brew_common::LogicalType::Integer,
        values: vec![Value::Integer(7), Value::Null],
    };
    app.append(text.clone()).unwrap();
    app.append(list.clone()).unwrap();
    app.append(Value::Null).unwrap();
    assert!(app.append(Value::Varchar("bad".into())).is_err());
    app.flush().unwrap();
    assert_eq!(db.value("select count(n) from t").unwrap(), Value::BigInt(64));
    app.append(Value::Integer(65)).unwrap();
    app.end_row().unwrap();
    app.close().unwrap();
    assert_eq!(db.value("select count(*) from t").unwrap(), Value::BigInt(66));
    assert_eq!(db.value("select s from t where id=65").unwrap(), text);
    assert_eq!(db.value("select xs from t where id=65").unwrap(), list);
    assert_eq!(db.value("select n from t where id=65").unwrap(), Value::Null);
}

#[test]
fn refused_seal_can_be_retried_without_losing_or_replaying_rows() {
    let db = Database::new();
    db.execute("create table t(i int, s varchar)").unwrap();
    let mut app = db.appender("t").unwrap();
    let row = |i| [Value::Integer(i), Value::Varchar(format!("a long string {i}"))];
    app.append_row(row(1)).unwrap();
    db.execute("set memory_limit='1B'").unwrap();
    assert!(app.flush().is_err());
    db.execute("set memory_limit='1GB'").unwrap();
    app.append_row(row(2)).unwrap();
    app.append(Value::Integer(3)).unwrap();
    db.execute("set memory_limit='1B'").unwrap();
    assert!(app.flush().is_err());
    db.execute("set memory_limit='1GB'").unwrap();
    app.flush().unwrap();
    assert_eq!(db.value("select count(*) from t").unwrap(), Value::BigInt(2));
    app.append(Value::Varchar("a long string 3".into())).unwrap();
    app.end_row().unwrap();
    app.close().unwrap();
    assert_eq!(db.value("select sum(i) from t").unwrap(), Value::HugeInt(6));
    assert_eq!(db.value("select s from t where i=1").unwrap(), row(1)[1]);
}

#[test]
fn refused_string_allocation_keeps_the_cursor_and_the_earlier_rows() {
    let db = Database::new();
    db.execute("create table t(i int, v varchar)").unwrap();
    let mut app = db.appender("t").unwrap();
    app.append_row([Value::Integer(1), Value::Varchar("a".into())]).unwrap();
    app.append(Value::Integer(2)).unwrap();
    db.execute("set memory_limit='1MB'").unwrap();
    assert!(app.append(Value::Varchar("x".repeat(2_000_000))).is_err());
    app.flush().unwrap();
    app.append(Value::Varchar("b".into())).unwrap();
    app.end_row().unwrap();
    app.close().unwrap();
    db.execute("set memory_limit='1GB'").unwrap();
    assert_eq!(db.value("select v from t where i=2").unwrap(), Value::Varchar("b".into()));
    assert_eq!(db.value("select count(*) from t").unwrap(), Value::BigInt(2));
}

#[test]
fn explain_insert_only_runs_under_analyze() {
    let db = Database::new();
    db.execute("CREATE TABLE dst(i INTEGER)").unwrap();
    db.execute("CREATE TABLE src AS SELECT i::INTEGER AS i FROM range(20) t(i)").unwrap();
    for (mode, n) in [("", 0), ("ANALYZE", 10)] {
        let result = db
            .query(&format!("EXPLAIN {mode} INSERT INTO dst SELECT i FROM src WHERE i < 10"))
            .unwrap();
        let Value::Varchar(plan) = result.value_at(0, 1) else { panic!("missing plan") };
        assert!(plan.contains("Insert") && plan.contains("Scan"), "{plan}");
        assert_eq!(db.table_len("dst").unwrap(), n);
    }
    db.execute("EXPLAIN INSERT INTO dst VALUES (42)").unwrap();
    assert_eq!(db.table_len("dst").unwrap(), 10);
}

#[test]
fn returning_failure_does_not_publish_rows() {
    let db = Database::new();
    db.execute("CREATE TABLE dst(i INTEGER PRIMARY KEY)").unwrap();
    assert!(db.execute("INSERT INTO dst VALUES (1),(300) RETURNING i::TINYINT").is_err());
    assert_eq!(db.table_len("dst").unwrap(), 0);
    db.execute("INSERT INTO dst VALUES (1)").unwrap();
}

#[test]
fn load_mapping_is_checked_before_indexing() {
    let db = Database::new();
    db.execute("CREATE TABLE d(i INTEGER)").unwrap();
    let con = db.connect();
    let target = con.load_target(&["d"]).unwrap();
    let c = vec![Value::Integer(5)];
    for (given, columns) in [
        (vec![1], vec![c.clone()]),
        (vec![0, 0], vec![c.clone(), c.clone()]),
        (vec![], vec![c]),
        (vec![0], vec![vec![]]),
    ] {
        assert!(con.load(&target, &given, columns, 1).is_err());
    }
    assert_eq!(db.table_len("d").unwrap(), 0);
}

#[test]
fn appender_uses_the_creating_connections_transaction() {
    let db = Database::new();
    db.execute("CREATE TABLE d(i INTEGER)").unwrap();
    let con = db.connect();
    con.execute("BEGIN").unwrap();
    let mut app = con.appender("d").unwrap();
    app.append_row([Value::Integer(4)]).unwrap();
    app.close().unwrap();
    assert_eq!(con.value("SELECT i FROM d").unwrap(), Value::Integer(4));
    con.execute("ROLLBACK").unwrap();
    assert_eq!(db.table_len("d").unwrap(), 0);
}

#[test]
fn both_backends_accept_the_insert_input_and_reject_late_overflow() {
    for backend in ["compiled", "vectorized"] {
        let db = Database::new();
        db.execute("CREATE TABLE src AS SELECT i::INTEGER AS i FROM range(8000) t(i)").unwrap();
        db.execute("CREATE TABLE dst(i INTEGER)").unwrap();
        db.execute(&format!("SET engine = '{backend}'")).unwrap();
        let result = db.execute("INSERT INTO dst SELECT i FROM src WHERE i >= 16").unwrap();
        let metrics = result.metrics().expect("insert report");
        assert_eq!(metrics.codegen.tier.is_some(), backend == "compiled");
        let root = metrics.operators.iter().find(|op| op.kind == "Insert").unwrap();
        assert_eq!((root.rows_in, root.rows_out), (7984, 7984));
        assert!(root.detail.as_ref().unwrap().contains(backend));
        assert_eq!(db.table_len("dst").unwrap(), 7984);
        assert!(db.refusals().is_empty(), "{:?}", db.refusals());
        assert!(db.execute("INSERT INTO dst SELECT i + 2147476000 FROM src").is_err());
        assert_eq!(db.table_len("dst").unwrap(), 7984);
    }
}
#[test]
fn defaults_are_evaluated_once_per_row_on_the_creating_session() {
    let db = Database::new();
    db.execute("CREATE SEQUENCE seq").unwrap();
    db.execute("CREATE TABLE d(i INTEGER DEFAULT nextval('seq'), j INTEGER)").unwrap();
    let con = db.connect();
    let mut app = con.appender("d").unwrap();
    app.append_default().unwrap();
    app.append(Value::Integer(99)).unwrap();
    app.end_row().unwrap();
    assert_eq!(con.value("SELECT nextval('seq')").unwrap(), Value::BigInt(2));
    app.close().unwrap();
    let target = con.load_target(&["d"]).unwrap();
    con.load(&target, &[1], vec![vec![Value::Integer(1); 3]], 3).unwrap();
    assert_eq!(con.value("SELECT nextval('seq')").unwrap(), Value::BigInt(6));
    assert_eq!(con.value("SELECT count(distinct i) FROM d").unwrap(), Value::BigInt(4));
}

#[test]
fn an_automatic_flush_failure_is_not_retried_on_drop() {
    let db = Database::new();
    db.execute("CREATE TABLE dst(i INTEGER CHECK (i >= 0))").unwrap();
    let mut app = db.appender("dst").unwrap();
    app.append_row([Value::Integer(5)]).unwrap();
    app.flush().unwrap();
    for _ in 0..262_143 {
        app.append_row([Value::Integer(1)]).unwrap();
    }
    assert_eq!(db.table_len("dst").unwrap(), 1);
    assert!(app.append_row([Value::Integer(-1)]).is_err());
    drop(app);
    assert_eq!(db.table_len("dst").unwrap(), 1);
}

#[test]
fn read_only_transaction_refuses_load_and_appender() {
    let db = Database::new();
    db.execute("CREATE TABLE dst(i INTEGER)").unwrap();
    let con = db.connect();
    let target = con.load_target(&["dst"]).unwrap();
    con.execute("BEGIN TRANSACTION READ ONLY").unwrap();
    assert!(con.load(&target, &[0], vec![vec![Value::Integer(1)]], 1).is_err());
    con.execute("ROLLBACK").unwrap();
    con.execute("BEGIN TRANSACTION READ ONLY").unwrap();
    let mut app = con.appender("dst").unwrap();
    app.append_row([Value::Integer(4)]).unwrap();
    assert!(app.flush().is_err());
    con.execute("ROLLBACK").unwrap();
    assert_eq!(db.table_len("dst").unwrap(), 0);
}

#[test]
fn schema_change_invalidates_an_appender_before_flushing() {
    let db = Database::new();
    db.execute("CREATE TABLE dst(i INTEGER)").unwrap();
    let mut app = db.appender("dst").unwrap();
    app.append_row([Value::Integer(3)]).unwrap();
    db.execute("ALTER TABLE dst ADD COLUMN j INTEGER").unwrap();
    assert!(app.flush().is_err());
    assert_eq!(db.table_len("dst").unwrap(), 0);
}

#[test]
fn a_duplicate_in_an_initial_load_does_not_replay_the_source() {
    let path = std::env::temp_dir().join(format!("brew-insert-once-{}.brew", std::process::id()));
    let db = Database::open(path.to_str().unwrap()).unwrap();
    db.execute("CREATE TABLE dst(i INTEGER PRIMARY KEY, j BIGINT)").unwrap();
    db.execute("CREATE SEQUENCE s").unwrap();
    db.execute("SET threads=1").unwrap();
    let error = db
        .execute("INSERT INTO dst SELECT i % 4096,nextval('s') FROM range(4097) t(i)")
        .unwrap_err();
    assert!(error.to_string().contains("duplicate key \"0\""), "{error}");
    assert_eq!(db.value("SELECT nextval('s')").unwrap(), Value::BigInt(4098));
    assert_eq!(db.table_len("dst").unwrap(), 0);
    db.execute("INSERT INTO dst VALUES (0,1)").unwrap();
    db.close().unwrap();
    let db = Database::open(path.to_str().unwrap()).unwrap();
    assert_eq!(db.table_len("dst").unwrap(), 1);
    db.close().unwrap();
    std::fs::remove_file(path).unwrap();
}

#[test]
fn generated_columns_are_recomputed_on_all_batch_inputs() {
    let db = Database::new();
    db.execute("CREATE TABLE g(i INTEGER,j INTEGER GENERATED ALWAYS AS (i+1),k INTEGER GENERATED ALWAYS AS (j+2))").unwrap();
    let con = db.connect();
    let target = con.load_target(&["g"]).unwrap();
    con.load(&target, &[0], vec![vec![Value::Integer(1)]], 1).unwrap();
    db.append("g", &[vec![Value::Integer(2), Value::Null, Value::Null]]).unwrap();
    let mut app = db.appender("g").unwrap();
    app.append_row([Value::Integer(3), Value::Null, Value::Null]).unwrap();
    app.close().unwrap();
    assert_eq!(db.value("SELECT count(*) FROM g WHERE j=i+1 AND k=i+3").unwrap(), Value::BigInt(3));
}

#[test]
fn a_failed_parallel_load_discards_all_partitions_before_retry() {
    let path = std::env::temp_dir().join(format!("brew-checked-load-{}.brew", std::process::id()));
    let db = Database::open(path.to_str().unwrap()).unwrap();
    db.execute("SET threads=4").unwrap();
    db.execute("SET engine='vectorized'").unwrap();
    db.execute("CREATE TABLE dst(i INTEGER PRIMARY KEY, j BIGINT NOT NULL)").unwrap();
    let duplicate =
        db.execute("INSERT INTO dst SELECT i % 262144, i FROM range(262145) t(i)").unwrap_err();
    assert!(duplicate.to_string().contains("duplicate key"), "{duplicate}");
    assert_eq!(db.table_len("dst").unwrap(), 0);
    let null = db
        .execute("INSERT INTO dst SELECT i, NULLIF(i, 262144) FROM range(262145) t(i)")
        .unwrap_err();
    assert!(null.to_string().to_lowercase().contains("null"), "{null}");
    assert_eq!(db.table_len("dst").unwrap(), 0);
    db.execute("INSERT INTO dst VALUES (0, 7)").unwrap();
    db.close().unwrap();
    let db = Database::open(path.to_str().unwrap()).unwrap();
    assert_eq!(db.value("SELECT j FROM dst").unwrap(), Value::BigInt(7));
    db.close().unwrap();
    std::fs::remove_file(path).unwrap();
}

#[test]
fn replacing_a_table_through_the_catalog_invalidates_existing_batches() {
    let db = Database::new();
    let name = brew_catalog::QualifiedName::new("memory", "main", "replaced");
    db.execute("CREATE TABLE replaced(i INTEGER)").unwrap();
    let old = db.with_catalog(|c| c.table(&name).unwrap().oid());
    let mut appender = db.appender("replaced").unwrap();
    appender.append_row([Value::Integer(7)]).unwrap();
    let fields = vec![brew::Field::new("i", brew::LogicalType::Integer)];
    db.with_catalog_mut(|catalog| {
        catalog.drop_table(&name).unwrap();
        catalog.create_table(name.clone(), fields.clone()).unwrap();
    });
    let (oid, revision) = db.with_catalog(|catalog| {
        let table = catalog.table(&name).unwrap();
        (table.oid(), table.revision())
    });
    assert_ne!(old, oid);
    db.with_table_storage(&name, |storage| {
        assert_eq!(storage.schema(), fields);
        assert_eq!(storage.revision(), revision);
    })
    .unwrap();
    assert!(appender.flush().is_err());
    drop(appender);
    assert_eq!(db.value("SELECT count(*) FROM replaced").unwrap(), Value::BigInt(0));
    db.execute("INSERT INTO replaced VALUES (8)").unwrap();
    assert_eq!(db.value("SELECT i FROM replaced").unwrap(), Value::Integer(8));
}

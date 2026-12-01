//! Real binder/prepared execution of explicitly captured function services.
use brew::{Database, Value};
use brew_common::{advisory::Locks, guc::Settings, session::Postgres};
use std::sync::Arc;
fn postgres(locks: &Arc<Locks>, backend: i32) -> Arc<Postgres> {
    Arc::new(Postgres {
        advisory: locks.clone(),
        settings: Settings::new(true),
        version: "PostgreSQL test".into(),
        input: None,
        backend,
        database: 1,
    })
}
#[test]
fn equal_backend_numbers_in_two_embeddings_do_not_release_each_others_locks() {
    let first = Database::new();
    let second = Database::new();
    let a = first.connect();
    let b = second.connect();
    let other = second.connect();
    let first_observer = first.connect();
    let first_scope = Arc::new(Locks::default());
    let second_scope = Arc::new(Locks::default());
    a.set_postgres(postgres(&first_scope, 1001));
    b.set_postgres(postgres(&second_scope, 1001));
    other.set_postgres(postgres(&second_scope, 1002));
    first_observer.set_postgres(postgres(&first_scope, 1002));
    assert_eq!(a.value("SELECT pg_try_advisory_lock(42)").unwrap(), Value::Boolean(true));
    assert_eq!(b.value("SELECT pg_try_advisory_lock(42)").unwrap(), Value::Boolean(true));
    assert_eq!(other.value("SELECT pg_try_advisory_lock(42)").unwrap(), Value::Boolean(false));
    assert_eq!(
        first_observer.value("SELECT pg_try_advisory_lock(42)").unwrap(),
        Value::Boolean(false)
    );
    drop(a);
    assert_eq!(
        first_observer.value("SELECT pg_try_advisory_lock(42)").unwrap(),
        Value::Boolean(true)
    );
    assert_eq!(other.value("SELECT pg_try_advisory_lock(42)").unwrap(), Value::Boolean(false));
    b.value("SELECT pg_advisory_unlock_all()").unwrap();
    assert_eq!(other.value("SELECT pg_try_advisory_lock(42)").unwrap(), Value::Boolean(true));
}
#[test]
fn sequence_rows_run_once_when_compiled_admission_falls_back() {
    for engine in ["vectorized", "compiled"] {
        let db = Database::new();
        db.execute(&format!("SET engine = '{engine}'")).unwrap();
        db.execute("CREATE SEQUENCE s START 1").unwrap();
        let rows =
            db.query("SELECT nextval('s') FROM range(3)").unwrap().rows().collect::<Vec<_>>();
        assert_eq!(
            rows,
            vec![vec![Value::BigInt(1)], vec![Value::BigInt(2)], vec![Value::BigInt(3)]]
        );
        assert_eq!(db.value("SELECT currval('s')").unwrap(), Value::BigInt(3));
        let prepared = db.prepare("SELECT nextval('s')").unwrap();
        assert_eq!(prepared.execute(&[]).unwrap().value_at(0, 0), Value::BigInt(4));
        assert_eq!(prepared.execute(&[]).unwrap().value_at(0, 0), Value::BigInt(5));
        assert_eq!(db.value("SELECT currval('s')").unwrap(), Value::BigInt(5));
    }
}
#[test]
fn prepared_insert_keeps_the_existing_sequence_default_fast_path() {
    let db = Database::new();
    db.execute("CREATE SEQUENCE s START 1").unwrap();
    db.execute("CREATE TABLE t(id BIGINT DEFAULT nextval('s'), v INTEGER)").unwrap();
    let prepared = db.prepare("INSERT INTO t(v) VALUES (?) RETURNING id").unwrap();
    assert_eq!(prepared.execute(&[Value::Integer(7)]).unwrap().value_at(0, 0), Value::BigInt(1));
    assert_eq!(prepared.execute(&[Value::Integer(8)]).unwrap().value_at(0, 0), Value::BigInt(2));
    db.value("SELECT setval('s', 40, false)").unwrap();
    assert_eq!(prepared.execute(&[Value::Integer(9)]).unwrap().value_at(0, 0), Value::BigInt(40));
}

#[test]
fn reseeding_one_connection_does_not_move_another_connections_draws() {
    for engine in ["vectorized", "compiled"] {
        let db = Database::new();
        db.execute(&format!("SET engine='{engine}'")).unwrap();
        let a = db.connect();
        let b = db.connect();
        a.value("SELECT setseed(0.5)").unwrap();
        b.value("SELECT setseed(0.5)").unwrap();
        assert_eq!(a.value("SELECT random()").unwrap(), Value::Double(0.851_113_188_628_732_5));
        a.value("SELECT setseed(-0.75)").unwrap();
        assert_eq!(b.value("SELECT random()").unwrap(), Value::Double(0.851_113_188_628_732_5));
        // A retained prepared callback takes its source from the same connection on every execution.
        let prepared = b.prepare("SELECT random()").unwrap();
        b.value("SELECT setseed(0.5)").unwrap();
        assert_eq!(
            prepared.execute(&[]).unwrap().value_at(0, 0),
            Value::Double(0.851_113_188_628_732_5)
        );
        assert_eq!(
            prepared.execute(&[]).unwrap().value_at(0, 0),
            Value::Double(0.002_978_387_269_385_594)
        );
    }
}

#[test]
fn prepared_temporal_and_json_calls_follow_the_current_session_zone() {
    for engine in ["vectorized", "compiled"] {
        let db = Database::new();
        db.execute(&format!("SET engine='{engine}'")).unwrap();
        let c = db.connect();
        let temporal = c.prepare("SELECT date_part('hour', ?::TIMESTAMPTZ)").unwrap();
        let json = c.prepare("SELECT to_json(?::TIMESTAMPTZ)").unwrap();
        for zone in ["UTC", "Asia/Shanghai", "America/New_York", "UTC"] {
            c.execute(&format!("SET TimeZone='{zone}'")).unwrap();
            assert_eq!(
                temporal.execute(&[Value::TimestampTz(0)]).unwrap().value_at(0, 0),
                c.value("SELECT date_part('hour',TIMESTAMPTZ '1970-01-01 00:00:00+00')").unwrap()
            );
            assert_eq!(
                json.execute(&[Value::TimestampTz(0)]).unwrap().value_at(0, 0),
                c.value("SELECT to_json(TIMESTAMPTZ '1970-01-01 00:00:00+00')").unwrap()
            );
        }
    }
}

#[test]
fn prepared_regex_errors_remain_deferred_until_a_branch_reads_rows() {
    let db = Database::new();
    db.execute("CREATE TABLE patterns(s VARCHAR)").unwrap();
    db.execute("INSERT INTO patterns VALUES ('google'),('a'),(NULL)").unwrap();
    let prepared = db
        .prepare("SELECT CASE WHEN ? THEN regexp_matches(s,'(') ELSE false END FROM patterns")
        .unwrap();
    let rows = prepared.execute(&[Value::Boolean(false)]).unwrap().rows().collect::<Vec<_>>();
    assert_eq!(rows, vec![vec![Value::Boolean(false)]; 3]);
    assert!(prepared.execute(&[Value::Boolean(true)]).is_err());
}

#[test]
fn postgres_clock_timestamp_uses_the_bound_zero_argument_batch_contract() {
    for engine in ["vectorized", "compiled"] {
        let db = Database::new();
        db.execute(&format!("SET engine='{engine}'")).unwrap();
        let c = db.connect();
        c.set_postgres(postgres(&Arc::default(), 1001));
        let rows = c
            .query("SELECT clock_timestamp() FROM (VALUES (1),(2),(3)) AS t(i)")
            .unwrap()
            .rows()
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|row| matches!(row.as_slice(),[Value::TimestampTz(v)] if *v>0)));
    }
}

#[test]
fn a_prepared_sequence_call_rebinds_after_drop_and_recreation() {
    let db = Database::new();
    db.execute("CREATE SEQUENCE s START 1").unwrap();
    let prepared = db.prepare("SELECT nextval('s')").unwrap();
    assert_eq!(prepared.execute(&[]).unwrap().value_at(0, 0), Value::BigInt(1));
    db.execute("DROP SEQUENCE s").unwrap();
    db.execute("CREATE SEQUENCE s START 100").unwrap();
    assert_eq!(prepared.execute(&[]).unwrap().value_at(0, 0), Value::BigInt(100));
}

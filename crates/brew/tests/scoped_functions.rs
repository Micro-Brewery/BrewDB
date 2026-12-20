//! Real binder/prepared execution of explicitly captured function services.
use brew::{Database, Value};
use brew_common::{advisory::Locks, guc::Settings, session::Postgres};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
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
fn offset_consumes_volatile_targets_in_both_dialects() {
    for engine in ["vectorized", "compiled"] {
        for pg in [false, true] {
            let db = Database::new();
            let c = db.connect();
            c.execute(&format!("SET engine = '{engine}'")).unwrap();
            c.execute("CREATE SEQUENCE s").unwrap();
            if pg {
                c.set_postgres(postgres(&Arc::default(), 1001));
            }
            let sql = "SELECT x, nextval('s') FROM (VALUES (1),(2) UNION ALL VALUES (3),(4)) t(x) \
                       WHERE nextval('s') % 2 = 0 LIMIT 1 OFFSET 1";
            assert!(c.plan(sql).unwrap().starts_with("Limit 1 offset 1"));
            let before = db.memory().used();
            let rows = c.query(sql).unwrap().rows().collect::<Vec<_>>();
            assert_eq!(rows, [vec![Value::Integer(4), Value::BigInt(6)]]);
            assert_eq!(c.value("SELECT nextval('s')").unwrap(), Value::BigInt(7));
            let error = c
                .query(
                    "SELECT (x || nextval('s')::VARCHAR)::INT FROM (VALUES ('skip'),('keep')) t(x) \
                     LIMIT 1 OFFSET 1",
                )
                .unwrap_err();
            assert!(error.to_string().contains("skip8"), "{error}");
            assert_eq!(db.memory().used(), before);
            if pg {
                // No prefix retry on the skipped error, and no speculation past a full LIMIT.
                assert_eq!(c.value("SELECT nextval('s')").unwrap(), Value::BigInt(9));
                let sql = "SELECT (x || nextval('s')::VARCHAR)::INT \
                           FROM (VALUES ('1'),('2'),('bad')) t(x) LIMIT 1 OFFSET 1";
                assert_eq!(c.value(sql).unwrap(), Value::Integer(211));
                assert_eq!(c.value("SELECT nextval('s')").unwrap(), Value::BigInt(12));
                // Asking for one more row exposes the error, after the original prefix.
                let error = c.query(&sql.replace("LIMIT 1", "LIMIT 2")).unwrap_err();
                assert!(error.to_string().contains("bad15"), "{error}");
                let prefix = c.rows_before_error().unwrap();
                assert_eq!(prefix.rows().collect::<Vec<_>>(), [vec![Value::Integer(214)]]);
                drop(prefix);
                assert_eq!(c.value("SELECT nextval('s')").unwrap(), Value::BigInt(16));
                assert_eq!(db.memory().used(), before);
            }
        }
    }
}

#[derive(Debug, Default)]
struct Counted {
    calls: AtomicUsize,
    rows: AtomicUsize,
    cancel: Option<brew_common::Cancel>,
}

impl brew::functions::ScalarFunction for Counted {
    fn evaluate(
        &self,
        args: brew::functions::ScalarFunctionArgs<'_>,
    ) -> brew::Result<brew::functions::Vector> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.rows.fetch_add(args.rows, Ordering::Relaxed);
        if let Some(cancel) = &self.cancel {
            cancel.cancel();
        }
        Ok(args.arguments[0].clone())
    }
}

fn register_counted(db: &Database, cancel: Option<brew_common::Cancel>) -> Arc<Counted> {
    use brew::LogicalType::BigInt;
    use brew::functions::{ErrorBehavior, FunctionDescriptor};
    let mut desc = FunctionDescriptor::scalar("counted", vec![BigInt], BigInt);
    desc.errors = ErrorBehavior::ExecutionOnly;
    let counted = Arc::new(Counted { cancel, ..Counted::default() });
    db.register_scalar(desc, counted.clone()).unwrap();
    counted
}

#[test]
fn postgres_volatile_projection_stops_at_the_first_failing_row() {
    for engine in ["vectorized", "compiled"] {
        let db = Database::new();
        let c = db.connect();
        c.execute(&format!("SET engine = '{engine}'")).unwrap();
        c.set_postgres(postgres(&Arc::default(), 1001));
        c.execute("CREATE SEQUENCE s").unwrap();
        let counted = register_counted(&db, None);
        let before = db.memory().used();
        // Only even rows reach the projection. The last column must not run on the failing row.
        let error = c.query(
            "SELECT i, counted(nextval('s')), (x || nextval('s')::text)::int, nextval('s') \
             FROM (VALUES (1,'skip'),(2,'1'),(3,'skip'),(4,'bad'),(6,'late')) t(i,x) WHERE i % 2 = 0"
        ).unwrap_err();
        assert!(error.to_string().contains("bad5"), "{error}");
        let prefix = c.rows_before_error().unwrap();
        assert_eq!(
            prefix.rows().collect::<Vec<_>>(),
            [vec![Value::Integer(2), Value::BigInt(1), Value::Integer(12), Value::BigInt(3)]]
        );
        drop(prefix);
        assert_eq!(counted.calls.load(Ordering::Relaxed), 2);
        assert_eq!(counted.rows.load(Ordering::Relaxed), 2);
        assert_eq!(c.value("SELECT nextval('s')").unwrap(), Value::BigInt(6));
        let error = c.query(
            "SELECT (x || counted(nextval('s'))::text)::int FROM (VALUES ('bad'),('late')) t(x)",
        ).unwrap_err();
        assert!(error.to_string().contains("bad7"), "{error}");
        assert!(c.rows_before_error().is_none_or(|rows| rows.is_empty()));
        assert_eq!(counted.calls.load(Ordering::Relaxed), 3);
        assert_eq!(counted.rows.load(Ordering::Relaxed), 3);
        assert_eq!(c.value("SELECT nextval('s')").unwrap(), Value::BigInt(8));
        assert_eq!(db.memory().used(), before);
    }
}

#[test]
fn postgres_volatile_projection_keeps_the_prefix_at_the_end_of_a_full_batch() {
    let db = Database::new();
    let c = db.connect();
    c.set_postgres(postgres(&Arc::default(), 1001));
    c.execute("CREATE SEQUENCE s").unwrap();
    let size = brew::VECTOR_SIZE;
    let error = c
        .query(&format!(
            "SELECT nextval('s'), (CASE WHEN i = {size} THEN 'bad' ELSE '1' END)::int \
             FROM generate_series(1, {}) t(i)",
            size + 3,
        ))
        .unwrap_err();
    assert!(error.to_string().contains("bad"), "{error}");
    let prefix = c.rows_before_error().unwrap();
    assert_eq!(prefix.chunk_count(), 1);
    assert_eq!(prefix.len(), size - 1);
    assert_eq!(prefix.value_at(size - 2, 0), Value::BigInt(size as i64 - 1));
    assert_eq!(c.value("SELECT nextval('s')").unwrap(), Value::BigInt(size as i64 + 1));
}

#[test]
fn postgres_volatile_projection_checks_cancellation_between_rows() {
    for engine in ["vectorized", "compiled"] {
        let db = Database::new();
        let c = db.connect();
        c.execute(&format!("SET engine = '{engine}'")).unwrap();
        c.set_postgres(postgres(&Arc::default(), 1001));
        c.execute("CREATE SEQUENCE s").unwrap();
        let counted = register_counted(&db, Some(c.cancel_flag()));
        let before = db.memory().used();
        let error =
            c.query("SELECT counted(nextval('s')) FROM generate_series(1, 8195)").unwrap_err();
        assert_eq!(error.code(), brew_common::ErrorCode::Interrupt);
        assert_eq!(counted.rows.load(Ordering::Relaxed), 1);
        assert_eq!(c.value("SELECT nextval('s')").unwrap(), Value::BigInt(2));
        assert_eq!(db.memory().used(), before);
    }
}

#[test]
fn postgres_volatile_projection_reuses_only_the_literal_argument() {
    use brew::LogicalType::BigInt;
    use brew::functions::{ErrorBehavior, FunctionDescriptor, Volatility};
    for cancel in [false, true] {
        let db = Database::new();
        let c = db.connect();
        c.set_postgres(postgres(&Arc::default(), 1001));
        let mut desc = FunctionDescriptor::scalar("observed", vec![BigInt], BigInt);
        desc.volatility = Volatility::Volatile;
        desc.errors = ErrorBehavior::ExecutionOnly;
        let counted =
            Arc::new(Counted { cancel: cancel.then(|| c.cancel_flag()), ..Counted::default() });
        db.register_scalar(desc, counted.clone()).unwrap();
        let result = c.query(
            "SELECT i, observed(7::bigint) FROM (VALUES (1),(2),(3),(4),(6)) t(i) WHERE i%2=0",
        );
        if cancel {
            assert_eq!(result.unwrap_err().code(), brew_common::ErrorCode::Interrupt);
        } else {
            assert_eq!(
                result.unwrap().rows().collect::<Vec<_>>(),
                [2, 4, 6].map(|i| vec![Value::Integer(i), Value::BigInt(7)])
            );
        }
        let expected = if cancel { 1 } else { 3 };
        assert_eq!(counted.calls.load(Ordering::Relaxed), expected);
        assert_eq!(counted.rows.load(Ordering::Relaxed), expected);
    }
}

#[test]
fn postgres_volatile_projection_stops_at_the_requested_row_across_batches() {
    let db = Database::new();
    let c = db.connect();
    c.set_postgres(postgres(&Arc::default(), 1001));
    c.execute("CREATE SEQUENCE s").unwrap();
    let size = brew::VECTOR_SIZE;
    let sql = format!("SELECT nextval('s') FROM generate_series(1, {})", size + 3);
    assert_eq!(
        c.value(&format!("{sql} LIMIT 1 OFFSET {size}")).unwrap(),
        Value::BigInt(size as i64 + 1)
    );
    assert_eq!(c.value("SELECT nextval('s')").unwrap(), Value::BigInt(size as i64 + 2));
    // Without a stopping consumer, keep delivering complete batches.
    let all = c.query(&sql).unwrap();
    assert_eq!(all.len(), size + 3);
    assert_eq!(all.chunk_count(), 2);
    // A nonvolatile projection still calls its function once per batch.
    let counted = register_counted(&db, None);
    let sql = format!("SELECT counted(i::bigint) FROM generate_series(1, {}) t(i)", size + 3);
    assert_eq!(c.query(&sql).unwrap().chunk_count(), 2);
    assert_eq!(counted.calls.load(Ordering::Relaxed), 2);
    assert_eq!(counted.rows.load(Ordering::Relaxed), size + 3);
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

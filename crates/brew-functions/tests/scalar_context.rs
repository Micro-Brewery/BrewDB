use brew_common::advisory::Locks;
use brew_common::sequence::{Counter, Options};
use brew_common::session::Postgres;
use brew_common::{Cancel, LogicalType, Session, Value};
use brew_expr::function::{BoundFunction, Signature};
use brew_functions::common::{FunctionView, ScalarBindContext};
use brew_vector::Vector;
use std::sync::Arc;

fn session(locks: &Arc<Locks>, backend: i32) -> Session {
    let mut session = Session::default();
    session.set_postgres(Some(Arc::new(Postgres {
        advisory: locks.clone(),
        settings: brew_common::guc::Settings::new(true),
        version: String::new(),
        input: None,
        backend,
        database: 1,
    })));
    session
}
fn bind(
    view: &FunctionView,
    name: &str,
    session: &Session,
    args: Vec<LogicalType>,
    returns: LogicalType,
) -> BoundFunction {
    view.bind_scoped_scalar(
        name,
        &Signature { arguments: args, returns },
        ScalarBindContext { session, sequence: None },
    )
    .unwrap()
    .unwrap()
}
fn take(function: &BoundFunction, key: i64) -> Value {
    function
        .evaluate(&[&Vector::constant(LogicalType::BigInt, Value::BigInt(key), 1)], 1)
        .unwrap()
        .value_at(0)
}
#[test]
fn equal_backend_numbers_in_different_scopes_keep_locks_and_cleanup_separate() {
    let view = brew_functions::scalar::context_functions().unwrap();
    let first = Arc::new(Locks::default());
    let second = Arc::new(Locks::default());
    let a = session(&first, 1001);
    let b = session(&second, 1001);
    let other = session(&second, 1002);
    let try_a =
        bind(&view, "pg_try_advisory_lock", &a, vec![LogicalType::BigInt], LogicalType::Boolean);
    let try_b =
        bind(&view, "pg_try_advisory_lock", &b, vec![LogicalType::BigInt], LogicalType::Boolean);
    let try_other = bind(
        &view,
        "pg_try_advisory_lock",
        &other,
        vec![LogicalType::BigInt],
        LogicalType::Boolean,
    );
    assert_ne!(try_a.id(), try_b.id());
    assert_eq!(take(&try_a, 42), Value::Boolean(true));
    assert_eq!(take(&try_b, 42), Value::Boolean(true));
    assert_eq!(take(&try_other, 42), Value::Boolean(false));
    first.end_session(1001);
    assert_eq!(take(&try_other, 42), Value::Boolean(false));
    second.end_session(1001);
    assert_eq!(take(&try_other, 42), Value::Boolean(true));
}
#[test]
fn prepared_sleep_reads_the_latest_cancel_in_its_own_scope() {
    let view = brew_functions::scalar::context_functions().unwrap();
    let first = Arc::new(Locks::default());
    let second = Arc::new(Locks::default());
    let a = session(&first, 1001);
    let b = session(&second, 1001);
    let wait_a = bind(&view, "pg_sleep", &a, vec![LogicalType::Double], LogicalType::Varchar);
    let wait_b = bind(&view, "pg_sleep", &b, vec![LogicalType::Double], LogicalType::Varchar);
    let cancelled = Cancel::new();
    cancelled.cancel();
    first.register(1001, cancelled.clone());
    second.register(1001, Cancel::new());
    let seconds = Vector::constant(LogicalType::Double, Value::Double(0.0), 1);
    assert!(wait_a.evaluate(&[&seconds], 1).is_err());
    assert_eq!(wait_b.evaluate(&[&seconds], 1).unwrap().value_at(0), Value::Varchar(String::new()));
    second.register(1001, cancelled);
    assert!(wait_b.evaluate(&[&seconds], 1).is_err());
    second.register(1001, Cancel::new());
    assert!(wait_b.evaluate(&[&seconds], 1).is_ok());
}
#[test]
fn sequence_binding_keeps_its_counter_and_does_not_collapse_constant_rows() {
    let view = brew_functions::scalar::context_functions().unwrap();
    let session = Session::default();
    let counter =
        Counter::register("s", Options { start: 1, increment: 1, min: 1, max: 100, cycle: false });
    let function = view
        .bind_scoped_scalar(
            "nextval",
            &Signature { arguments: vec![LogicalType::Varchar], returns: LogicalType::BigInt },
            ScalarBindContext { session: &session, sequence: Some(&counter) },
        )
        .unwrap()
        .unwrap();
    assert_eq!(counter.uses(), 0);
    assert!(!function.descriptor().folds());
    drop(view);
    drop(counter);
    let name = Vector::constant(LogicalType::Varchar, Value::Varchar("s".to_owned()), 3);
    let values = function.evaluate(&[&name], 3).unwrap();
    assert_eq!(
        (0..3).map(|row| values.value_at(row)).collect::<Vec<_>>(),
        vec![Value::BigInt(1), Value::BigInt(2), Value::BigInt(3)]
    );
    let null = Vector::constant(LogicalType::Varchar, Value::Null, 1);
    assert_eq!(function.evaluate(&[&null], 1).unwrap().value_at(0), Value::Null);
    let one = name.slice(0, 1).unwrap();
    assert_eq!(function.evaluate(&[&one], 1).unwrap().value_at(0), Value::BigInt(4));
}
#[test]
fn scoped_factories_refuse_incorrect_final_signatures() {
    let view = brew_functions::scalar::context_functions().unwrap();
    let locks = Arc::new(Locks::default());
    let session = session(&locks, 1001);
    let signature =
        Signature { arguments: vec![LogicalType::Double], returns: LogicalType::Boolean };
    assert!(
        view.bind_scoped_scalar(
            "pg_try_advisory_lock",
            &signature,
            ScalarBindContext { session: &session, sequence: None }
        )
        .unwrap()
        .is_none()
    );
    let signature =
        Signature { arguments: vec![LogicalType::Double], returns: LogicalType::BigInt };
    assert!(
        view.bind_scoped_scalar(
            "pg_sleep",
            &signature,
            ScalarBindContext { session: &session, sequence: None }
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn a_registered_zero_argument_json_builder_obeys_the_batch_row_count() {
    let mut registry = brew_functions::common::FunctionRegistry::default();
    brew_functions::scalar::register_all(&mut registry).unwrap();
    let function = registry
        .view()
        .bind_scalar("json_array", &Signature { arguments: vec![], returns: LogicalType::Json })
        .unwrap()
        .unwrap();
    assert_eq!(function.evaluate(&[], 0).unwrap().len(), 0);
    let answer = function.evaluate(&[], 4).unwrap();
    assert_eq!(answer.len(), 4);
    // row at a time: validate every row of this four-row public batch contract test.
    for row in 0..4 {
        assert_eq!(answer.value_at(row), Value::Varchar("[]".into()));
    }
}

#[test]
fn pure_postgres_and_json_builtins_retain_the_original_compiled_entry() {
    let mut registry = brew_functions::common::FunctionRegistry::default();
    brew_functions::scalar::register_all(&mut registry).unwrap();
    let postgres = registry
        .view()
        .bind_scalar(
            "__brew_pgproc_quote_literal",
            &Signature { arguments: vec![LogicalType::Varchar], returns: LogicalType::Varchar },
        )
        .unwrap()
        .unwrap();
    assert_eq!(postgres.scalar().unwrap().builtin_lowering(), Some("__brew_pgproc_quote_literal"));
    let text =
        Vector::from_values(LogicalType::Varchar, &[Value::Varchar("a'b".into()), Value::Null])
            .unwrap();
    let answer = postgres.evaluate(&[&text], 2).unwrap();
    assert_eq!(answer.value_at(0), Value::Varchar("'a''b'".into()));
    assert_eq!(answer.value_at(1), Value::Null);
    let json = registry
        .view()
        .bind_scalar(
            "json_valid",
            &Signature { arguments: vec![LogicalType::Varchar], returns: LogicalType::Boolean },
        )
        .unwrap()
        .unwrap();
    assert_eq!(json.scalar().unwrap().builtin_lowering(), Some("json_valid"));
    let texts = Vector::from_values(
        LogicalType::Varchar,
        &[Value::Varchar("{}".into()), Value::Varchar("oops".into()), Value::Null],
    )
    .unwrap();
    let answer = json.evaluate(&[&texts], 3).unwrap();
    assert_eq!(answer.value_at(0), Value::Boolean(true));
    assert_eq!(answer.value_at(1), Value::Boolean(false));
    assert_eq!(answer.value_at(2), Value::Null);
}

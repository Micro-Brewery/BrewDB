//! Public embedding API integration, with a genuinely new function implemented only here.
use brew::functions::{
    ErrorBehavior, FunctionDescriptor, NullBehavior, ScalarFunction, Vector, Volatility,
};
use brew::{Database, Error, LogicalType, Result, Value};
use brew_logical_planner as logical;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
#[derive(Debug)]
struct Add {
    amount: i64,
    compiled: bool,
    calls: Arc<AtomicUsize>,
}
impl ScalarFunction for Add {
    fn evaluate(&self, call: brew::functions::ScalarFunctionArgs<'_>) -> Result<Vector> {
        let arguments = call.arguments;
        let rows = call.rows;
        self.calls.fetch_add(1, Ordering::Relaxed);
        let values = (0..rows)
            .map(|r| match arguments[0].value_at(r) {
                Value::BigInt(n) => n
                    .checked_add(self.amount)
                    .map(Value::BigInt)
                    .ok_or_else(|| Error::out_of_range("custom checked addition overflow")),
                Value::Integer(n) => Ok(Value::Integer(n + self.amount as i32)),
                _ => Err(Error::invalid_input("strict implementation must not receive NULL")),
            })
            .collect::<Result<Vec<_>>>()?;
        Vector::from_values(arguments[0].logical_type().clone(), &values)
    }
    fn supports_compiled_vcall(&self) -> bool {
        self.compiled
    }
}
fn register(
    db: &Database,
    name: &str,
    ty: LogicalType,
    amount: i64,
    compiled: bool,
    folds: bool,
) -> Arc<AtomicUsize> {
    let mut descriptor = FunctionDescriptor::scalar(name, vec![ty.clone()], ty);
    descriptor.null_behavior = NullBehavior::Strict;
    if !folds {
        descriptor.errors = ErrorBehavior::ExecutionOnly;
    }
    let calls = Arc::new(AtomicUsize::new(0));
    db.register_scalar(descriptor, Arc::new(Add { amount, compiled, calls: calls.clone() }))
        .unwrap();
    calls
}
#[test]
fn a_real_user_function_runs_ordinary_prepared_constant_batch_and_compiled() {
    for engine in ["vectorized", "compiled"] {
        let db = Database::new();
        db.execute(&format!("SET engine = '{engine}'")).unwrap();
        register(&db, "custom_add", LogicalType::BigInt, 7, true, false);
        assert_eq!(db.value("SELECT custom_add(3::BIGINT)").unwrap(), Value::BigInt(10));
        let without_parameters = db.prepare("SELECT custom_add(6::BIGINT)").unwrap();
        assert_eq!(without_parameters.execute(&[]).unwrap().value_at(0, 0), Value::BigInt(13));
        let stmt = db.prepare("SELECT custom_add(?::BIGINT)").unwrap();
        assert_eq!(stmt.execute(&[Value::BigInt(5)]).unwrap().value_at(0, 0), Value::BigInt(12));
        let rows = db
            .query("SELECT custom_add(i) FROM (VALUES (1::BIGINT),(NULL::BIGINT),(9::BIGINT)) t(i)")
            .unwrap();
        assert_eq!(
            rows.rows().collect::<Vec<_>>(),
            vec![vec![Value::BigInt(8)], vec![Value::Null], vec![Value::BigInt(16)]]
        );
        if engine == "compiled" {
            assert!(db.refusals().is_empty(), "{:?}", db.refusals());
        }
    }
}
#[test]
fn batch_only_function_falls_back_before_execution_and_is_called_per_batch() {
    let db = Database::new();
    db.execute("SET engine = 'compiled'").unwrap();
    let calls = register(&db, "batch_add", LogicalType::BigInt, 2, false, false);
    db.execute("CREATE TABLE udf_input AS SELECT i FROM range(2000) t(i)").unwrap();
    let result = db.query("SELECT batch_add(i) FROM udf_input").unwrap();
    assert_eq!(result.len(), 2000);
    assert_eq!(result.value_at(1999, 0), Value::BigInt(2001));
    assert!(calls.load(Ordering::Relaxed) <= 2);
    assert!(db.refusals().iter().any(|s| s.contains("requires batch execution")));
}
#[test]
fn snapshots_aliases_overloads_conflicts_and_cached_descriptions_observe_registration() {
    let db = Database::new();
    let before = db.functions();
    let mut descriptor =
        FunctionDescriptor::scalar("choice", vec![LogicalType::BigInt], LogicalType::BigInt);
    descriptor.aliases = vec!["choice_alias".into()];
    descriptor.null_behavior = NullBehavior::Strict;
    let f = Arc::new(Add { amount: 10, compiled: true, calls: Arc::default() });
    let id = db.register_scalar(descriptor.clone(), f.clone()).unwrap();
    let view = db.functions();
    assert!(!before.contains("choice"));
    assert_eq!(view.resolve("CHOICE_ALIAS", &[LogicalType::BigInt]).unwrap().unwrap().id(), id);
    let version = view.version();
    assert_eq!(view.resolve("choice", &[LogicalType::BigInt]).unwrap().unwrap().version(), version);
    assert!(db.register_scalar(descriptor, f).is_err());
    assert_eq!(db.functions().version(), version);
    assert_eq!(db.value("SELECT choice_alias(1::BIGINT)").unwrap(), Value::BigInt(11));
    let statement = db.prepare("SELECT choice(?::INTEGER)").unwrap();
    assert_eq!(statement.execute(&[Value::Integer(1)]).unwrap().value_at(0, 0), Value::BigInt(11));
    assert_eq!(
        statement.describe(&[Some(LogicalType::Integer)]).unwrap().fields.unwrap()[0].ty,
        LogicalType::BigInt
    );
    register(&db, "choice", LogicalType::Integer, 20, true, true);
    assert_eq!(
        statement.describe(&[Some(LogicalType::Integer)]).unwrap().fields.unwrap()[0].ty,
        LogicalType::Integer
    );
    db.execute("PREPARE registered_named AS SELECT choice($1::INTEGER)").unwrap();
    assert_eq!(db.query("EXECUTE registered_named(1)").unwrap().value_at(0, 0), Value::Integer(21));
    assert_eq!(statement.execute(&[Value::Integer(1)]).unwrap().value_at(0, 0), Value::Integer(21));
    assert_eq!(db.value("SELECT choice(1::INTEGER)").unwrap(), Value::Integer(21));
    assert_eq!(db.value("SELECT choice(1::INTEGER)").unwrap(), Value::Integer(21));
    assert!(
        view.resolve("choice", &[LogicalType::Integer])
            .unwrap()
            .unwrap()
            .descriptor()
            .signature
            .returns
            == LogicalType::BigInt
    );
    let other = Database::new();
    assert!(other.value("SELECT choice(1)").is_err());
}
#[test]
fn null_and_overflow_follow_the_same_execution_boundary() {
    let db = Database::new();
    let calls = register(&db, "checked_add", LogicalType::BigInt, 1, true, false);
    assert_eq!(db.value("SELECT checked_add(NULL::BIGINT)").unwrap(), Value::Null);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert!(db.plan("SELECT checked_add(9223372036854775807::BIGINT)").is_ok());
    for engine in ["vectorized", "compiled"] {
        db.execute(&format!("SET engine='{engine}'")).unwrap();
        assert!(
            db.value("SELECT checked_add(9223372036854775807::BIGINT)")
                .unwrap_err()
                .message()
                .contains("custom checked addition overflow")
        );
        assert_eq!(db.value("SELECT CASE WHEN false THEN checked_add(9223372036854775807::BIGINT) ELSE 3::BIGINT END").unwrap(),Value::BigInt(3));
        assert_eq!(db.value("SELECT abs(-12::BIGINT)").unwrap(), Value::BigInt(12));
        assert!(db.value("SELECT abs('-9223372036854775808'::BIGINT)").is_err());
    }
    let mut descriptor = FunctionDescriptor::scalar("bad", vec![], LogicalType::BigInt);
    descriptor.volatility = Volatility::Volatile;
    descriptor.retry_safe = false;
    assert!(
        db.register_scalar(
            descriptor,
            Arc::new(Add { amount: 0, compiled: false, calls: Arc::default() })
        )
        .is_err()
    );
}

#[test]
fn a_registration_during_constant_folding_cannot_stamp_an_old_plan_as_current() {
    use std::sync::Barrier;
    #[derive(Debug)]
    struct Paused {
        entered: Arc<Barrier>,
        released: Arc<Barrier>,
    }
    impl ScalarFunction for Paused {
        fn evaluate(&self, call: brew::functions::ScalarFunctionArgs<'_>) -> Result<Vector> {
            let args = call.arguments;
            let rows = call.rows;
            self.entered.wait();
            self.released.wait();
            Vector::from_values(
                LogicalType::BigInt,
                &vec![
                    Value::BigInt(match args[0].value_at(0) {
                        Value::BigInt(n) => n + 10,
                        _ => 0,
                    });
                    rows
                ],
            )
        }
    }
    let db = Database::new();
    let entered = Arc::new(Barrier::new(2));
    let released = Arc::new(Barrier::new(2));
    db.register_scalar(
        FunctionDescriptor::scalar("racing_choice", vec![LogicalType::BigInt], LogicalType::BigInt),
        Arc::new(Paused { entered: entered.clone(), released: released.clone() }),
    )
    .unwrap();
    let worker = db.clone();
    let thread = std::thread::spawn(move || worker.value("SELECT racing_choice(1::INTEGER)"));
    entered.wait();
    register(&db, "racing_choice", LogicalType::Integer, 20, true, true);
    released.wait();
    assert_eq!(thread.join().unwrap().unwrap(), Value::BigInt(11));
    assert_eq!(db.value("SELECT racing_choice(1::INTEGER)").unwrap(), Value::Integer(21));
}

#[test]
fn a_bound_plan_retains_its_selected_implementation_after_the_registry_owner_is_dropped() {
    let db = Database::new();
    register(&db, "leased_add", LogicalType::BigInt, 9, true, false);
    let parameters = brew_logical_planner::bind::Parameters::new().with_functions(db.functions());
    let ast = brew_parser_duckdb::parse_ast("SELECT leased_add(1::BIGINT)").unwrap();
    let catalog = brew_catalog::Catalog::new();
    let plan = brew_logical_planner::bind::bind_with(
        &ast,
        &catalog,
        &parameters,
        &brew_common::Session::new(),
    )
    .unwrap();
    let mut cloned = plan.clone();
    drop(plan);
    drop(parameters);
    drop(db);
    brew_logical_planner::optimizer::optimize(&mut cloned).unwrap();
    let root = cloned.root();
    let Some(logical::Project { exprs, .. }) =
        (cloned.node(root)).downcast_ref::<logical::Project>().copied()
    else {
        panic!("projection")
    };
    let expr = cloned.expr_list(exprs)[0];
    let schema = brew_exec_vectorized::Schema::new(Vec::new(), Vec::new()).unwrap();
    let chunk = brew_vector::Chunk::with_rows(Vec::new(), 1).unwrap();
    let walked = brew_exec_vectorized::evaluate(&cloned, expr, &schema, &chunk).unwrap();
    assert_eq!(walked.value_at(0), Value::BigInt(10));
    let prepared = brew_exec_vectorized::Prepared::new(&cloned, &[expr], &schema).unwrap();
    drop(cloned);
    assert_eq!(
        prepared.evaluate_one(&chunk, &mut prepared.scratch()).unwrap().value_at(0),
        Value::BigInt(10)
    );
}

#[test]
fn syntax_and_existing_function_names_are_atomic_registration_conflicts() {
    let db = Database::new();
    db.execute("create schema s; create macro s.local_macro(x) as x; use s").unwrap();
    let before = db.functions().version();
    for name in ["try", "abs", "unnest", "current_user", "local_macro"] {
        let descriptor =
            FunctionDescriptor::scalar(name, vec![LogicalType::BigInt], LogicalType::BigInt);
        assert!(
            db.register_scalar(
                descriptor,
                Arc::new(Add { amount: 7, compiled: true, calls: Arc::default() })
            )
            .is_err()
        );
    }
    let mut descriptor = FunctionDescriptor::scalar(
        "available_name",
        vec![LogicalType::BigInt],
        LogicalType::BigInt,
    );
    for alias in ["TRY", "LOCAL_MACRO"] {
        descriptor.aliases = vec![alias.into()];
        assert!(
            db.register_scalar(
                descriptor.clone(),
                Arc::new(Add { amount: 7, compiled: true, calls: Arc::default() })
            )
            .is_err()
        );
    }
    assert!(!db.functions().contains("available_name"));
    assert_eq!(db.functions().version(), before);
}

#[test]
fn unsupported_or_mismatched_execution_families_fail_during_binding() {
    #[derive(Debug)]
    struct Window;
    impl brew_expr::function::WindowFunction for Window {
        fn evaluate_frame(&self, _: brew_expr::function::WindowFunctionArgs<'_>) -> Result<Value> {
            panic!("an unsupported execution family must not execute");
        }
    }
    let ast = brew_parser_duckdb::parse_ast("SELECT not_a_scalar(1::BIGINT)").unwrap();
    let catalog = brew_catalog::Catalog::new();
    let mut descriptor =
        FunctionDescriptor::scalar("not_a_scalar", vec![LogicalType::BigInt], LogicalType::BigInt);
    descriptor.kind = brew_expr::function::FunctionKind::Window;
    let mut functions = brew_functions::common::FunctionRegistry::default();
    functions.register_window(descriptor.clone(), Arc::new(Window)).unwrap();
    let parameters = brew_logical_planner::bind::Parameters::new().with_functions(functions.view());
    let error = brew_logical_planner::bind::bind_with(
        &ast,
        &catalog,
        &parameters,
        &brew_common::Session::new(),
    )
    .unwrap_err();
    assert_eq!(error.code(), brew::ErrorCode::Binder);
    assert!(error.message().contains("execution family"));
    // A higher-layer generic registry may hold arbitrary factory payloads. The binder still
    // checks the actual implementation family rather than trusting a mismatched descriptor.
    descriptor.kind = brew_expr::function::FunctionKind::Scalar;
    let mut generic = brew_functions::common::Registry::default();
    generic
        .register(descriptor, brew_expr::function::FunctionImplementation::Window(Arc::new(Window)))
        .unwrap();
    let parameters = brew_logical_planner::bind::Parameters::new().with_functions(generic.view());
    let error = brew_logical_planner::bind::bind_with(
        &ast,
        &catalog,
        &parameters,
        &brew_common::Session::new(),
    )
    .unwrap_err();
    assert_eq!(error.code(), brew::ErrorCode::Binder);
}

#[test]
fn builtin_factories_keep_typed_leases_aliases_and_literal_dependent_returns() {
    let db = Database::new();
    let view = db.functions();
    let integer = view.resolve("abs", &[LogicalType::Integer]).unwrap().unwrap();
    let same = view.resolve("ABS", &[LogicalType::Integer]).unwrap().unwrap();
    let bigint = view.resolve("abs", &[LogicalType::BigInt]).unwrap().unwrap();
    assert_eq!(integer.id(), same.id());
    assert_ne!(integer.id(), bigint.id());
    let power =
        view.resolve("power", &[LogicalType::Double, LogicalType::Double]).unwrap().unwrap();
    assert_eq!(power.descriptor().name, "pow");
    assert!(power.descriptor().aliases.iter().any(|alias| alias == "power"));
    let signature = brew_expr::function::Signature {
        arguments: vec![LogicalType::Decimal { width: 5, scale: 2 }, LogicalType::Integer],
        returns: LogicalType::Decimal { width: 5, scale: 1 },
    };
    let rounded = view.bind_scalar("round", &signature).unwrap().unwrap();
    drop(view);
    drop(db);
    let input = Vector::constant(
        signature.arguments[0].clone(),
        Value::Decimal { unscaled: 1234, width: 5, scale: 2 },
        3,
    );
    let precision = Vector::constant(LogicalType::Integer, Value::Integer(1), 3);
    assert_eq!(
        rounded.evaluate(&[&input, &precision], 3).unwrap().value_at(2),
        Value::Decimal { unscaled: 123, width: 5, scale: 1 }
    );
    let source = Vector::constant(LogicalType::Integer, Value::Integer(-8), 2);
    assert_eq!(integer.evaluate(&[&source], 2).unwrap().value_at(1), Value::Integer(8));
}

#[test]
fn migrated_numeric_calls_keep_both_execution_paths_and_nulls() {
    for engine in ["vectorized", "compiled"] {
        let db = Database::new();
        db.execute(&format!("SET engine='{engine}'")).unwrap();
        let rows=db.query("SELECT i+1, i*2, abs(i), xor(i,7), bit_count(i) FROM (VALUES (-2),(NULL),(3)) t(i)").unwrap();
        assert_eq!(
            rows.rows().collect::<Vec<_>>(),
            vec![
                vec![
                    Value::Integer(-1),
                    Value::Integer(-4),
                    Value::Integer(2),
                    Value::Integer(-7),
                    Value::TinyInt(31)
                ],
                vec![Value::Null; 5],
                vec![
                    Value::Integer(4),
                    Value::Integer(6),
                    Value::Integer(3),
                    Value::Integer(4),
                    Value::TinyInt(2)
                ],
            ]
        );
        if engine == "compiled" {
            assert!(db.refusals().is_empty(), "{:?}", db.refusals());
        }
        assert_eq!(
            db.value("SELECT round(12.34::DECIMAL(5,2),1)").unwrap(),
            Value::Decimal { unscaled: 123, width: 5, scale: 1 }
        );
        assert_eq!(
            db.value("SELECT DATE '2020-01-03' - DATE '2020-01-01'").unwrap(),
            Value::BigInt(2)
        );
        assert_eq!(db.value("SELECT to_base(255,16,4)").unwrap(), Value::Varchar("00FF".into()));
        assert_eq!(
            db.value("SELECT hex(from_base64('YWI='))").unwrap(),
            Value::Varchar("6162".into())
        );
    }
}

#[test]
fn numeric_factory_renders_division_context_only_on_error() {
    let db = Database::new();
    let function = db
        .functions()
        .resolve("//", &[LogicalType::Integer, LogicalType::Integer])
        .unwrap()
        .unwrap();
    let left = Vector::constant(LogicalType::Integer, Value::Integer(7), 2);
    let good = Vector::constant(LogicalType::Integer, Value::Integer(2), 2);
    let zero = Vector::constant(LogicalType::Integer, Value::Integer(0), 2);
    let renders = AtomicUsize::new(0);
    let written = || {
        renders.fetch_add(1, Ordering::Relaxed);
        "i // j".to_owned()
    };
    assert_eq!(
        function.evaluate_written(&[&left, &good], 2, Some(&written)).unwrap().value_at(0),
        Value::Integer(3)
    );
    assert_eq!(renders.load(Ordering::Relaxed), 0);
    let error = function.evaluate_written(&[&left, &zero], 2, Some(&written)).unwrap_err();
    assert!(error.message().contains("i // j"), "{error}");
    assert_eq!(renders.load(Ordering::Relaxed), 1);
}

#[test]
fn literal_aware_json_typing_uses_the_same_definition_as_sql_binding() {
    use brew::functions::Nullability;
    use brew_functions::common::FunctionBindArgs;
    let db = Database::new();
    let types = [LogicalType::Varchar, LogicalType::Varchar];
    let literals = [None, Some(Value::Varchar("$[*]".into()))];
    let function = db
        .functions()
        .resolve_with(
            "json_extract",
            FunctionBindArgs {
                types: &types,
                literals: &literals,
                nullability: &[Nullability::Unknown; 2],
            },
        )
        .unwrap()
        .unwrap();
    assert!(matches!(function.return_field().logical_type, LogicalType::List(_)));
    assert_eq!(
        db.value("SELECT json_extract('[1,2]', '$[*]')").unwrap(),
        function
            .evaluate(
                &[
                    &Vector::constant(LogicalType::Varchar, Value::Varchar("[1,2]".into()), 1),
                    &Vector::constant(LogicalType::Varchar, Value::Varchar("$[*]".into()), 1),
                ],
                1
            )
            .unwrap()
            .value_at(0)
    );
    let entry =
        brew_functions::function_entries().into_iter().find(|entry| entry.name == "error").unwrap();
    let error = db.functions().resolve("error", &[LogicalType::Varchar]).unwrap().unwrap();
    assert_eq!(entry.has_side_effects, Some(error.descriptor().side_effects));
    assert_eq!(entry.stability, Some("VOLATILE"));
}

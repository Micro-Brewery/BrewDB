//! Registered nested definitions retain leases, batch semantics and backend compatibility.
use brew::{Database, Value};
use brew_logical_planner as logical;
#[test]
fn specialized_binder_calls_retain_implementations() {
    let database = Database::new();
    let parameters =
        brew_logical_planner::bind::Parameters::new().with_functions(database.functions());
    let ast = brew_parser_duckdb::parse_ast("SELECT list_reverse([1,2]), map_keys(map([1],[2])), struct_pack(a:=1), union_value(a:=1), list_aggr([1,2],'sum')").unwrap();
    let plan = brew_logical_planner::bind::bind_with(
        &ast,
        &brew_catalog::Catalog::new(),
        &parameters,
        &brew_common::Session::new(),
    )
    .unwrap();
    let Some(logical::Project { exprs, .. }) =
        (plan.node(plan.root())).downcast_ref::<logical::Project>().copied()
    else {
        panic!("project")
    };
    for &expr in plan.expr_list(exprs) {
        let Some(&brew_logical_planner::FunctionExpr { name, .. }) =
            plan.expr_as::<brew_logical_planner::FunctionExpr>(expr)
        else {
            panic!("function")
        };
        assert!(plan.function(name).is_some(), "{}", plan.function_name(name));
    }
}
#[test]
fn shared_text_and_nested_overloads_run_in_both_backends_and_prepared_statements() {
    for engine in ["vectorized", "compiled"] {
        let database = Database::new();
        database.execute(&format!("SET engine='{engine}'")).unwrap();
        let query = "SELECT length('abc'), length([1,NULL]), contains('abc','b'), contains([1,NULL],1), repeat('x',2), repeat([1,NULL],2), 'a'||'b', [1]||[2]";
        let expected = vec![
            Value::BigInt(3),
            Value::BigInt(2),
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Varchar("xx".into()),
            Value::List {
                element: brew::LogicalType::Integer,
                values: vec![Value::Integer(1), Value::Null, Value::Integer(1), Value::Null],
            },
            Value::Varchar("ab".into()),
            Value::List {
                element: brew::LogicalType::Integer,
                values: vec![Value::Integer(1), Value::Integer(2)],
            },
        ];
        assert_eq!(database.query(query).unwrap().rows().next().unwrap(), expected);
        assert_eq!(
            database.prepare(query).unwrap().execute(&[]).unwrap().rows().next().unwrap(),
            expected
        );
        database
            .execute("CREATE TABLE nested_input AS SELECT [i, i+1] AS l, i FROM range(2050) t(i)")
            .unwrap();
        let rows = database.query("SELECT list_transform(l, lambda x: x+i), list_reduce(l, lambda a,b: a+b), list_aggr(l,'sum'), map_extract_value(map(l,l),i) FROM nested_input ORDER BY i").unwrap();
        assert_eq!(rows.len(), 2050);
        assert_eq!(
            rows.value_at(2049, 0),
            Value::List {
                element: brew::LogicalType::BigInt,
                values: vec![Value::BigInt(4098), Value::BigInt(4099)]
            }
        );
        assert_eq!(rows.value_at(2049, 1), Value::BigInt(4099));
        assert_eq!(rows.value_at(2049, 2).to_string(), "4099");
        assert_eq!(rows.value_at(2049, 3), Value::BigInt(2049));
    }
}

#[test]
fn prepared_row_placeholders_keep_inferred_field_types() {
    let database = Database::new();
    let statement = database.prepare("SELECT (?::INTEGER, ?::VARCHAR) = (1, 'x')").unwrap();
    assert_eq!(
        statement.execute(&[Value::Integer(1), Value::Varchar("x".into())]).unwrap().value_at(0, 0),
        Value::Boolean(true)
    );
    assert_eq!(database.value("SELECT (1, 'x') IN (SELECT 1, 'x')").unwrap(), Value::Boolean(true));
}

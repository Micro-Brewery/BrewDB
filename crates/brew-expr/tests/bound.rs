//! Expression consumers need no relational plan and retain arena-local references on clone.

use brew_common::{LogicalType, Span, Value};
use brew_expr::{
    CastExpr, ColumnBinding, ColumnExpr, ConstantExpr, ExprAccess, ExprArena, LambdaExpr,
    LambdaParamExpr, Slice, SortKey, WindowExpr,
};

#[test]
fn window_traversal_reads_ordering_columns_and_lambda_parameters_without_a_plan() {
    let mut arena = ExprArena::default();
    let parameter = arena.add_expression_at(
        LambdaParamExpr { binding: ColumnBinding::new(8, 0) },
        LogicalType::BigInt,
        Span::new(4, 8),
    );
    let lambda = arena.add_expression(
        LambdaExpr { table: 8, params: Slice::EMPTY, body: parameter },
        LogicalType::BigInt,
    );
    let order_column = arena.add_expression_at(
        ColumnExpr { binding: ColumnBinding::new(2, 1) },
        LogicalType::BigInt,
        Span::new(10, 12),
    );
    let predicate = arena.add_constant(Value::Boolean(true));
    let args = arena.add_expr_list(&[lambda]);
    let order = arena.add_sort_keys(&[SortKey {
        expr: order_column,
        descending: true,
        nulls_first: false,
    }]);
    let name = arena.intern("window_extension");
    let window = arena.add_expression(
        WindowExpr {
            name,
            args,
            distinct: false,
            filter: Some(predicate),
            ignore_nulls: true,
            order,
        },
        LogicalType::BigInt,
    );
    arena.validate().unwrap();
    let mut columns = Vec::new();
    let mut parameters = Vec::new();
    arena.read_columns(window, &mut |reference, binding| columns.push((reference, binding)));
    arena.read_parameters(window, &mut |binding| parameters.push(binding));
    assert_eq!(columns, [(order_column, ColumnBinding::new(2, 1))]);
    assert_eq!(parameters, [ColumnBinding::new(8, 0)]);
    assert_eq!(arena.expr_span(window), Span::new(4, 12));
    let copy = arena.clone();
    assert_eq!(copy.expr_list(args), arena.expr_list(args));
    assert_eq!(copy.sort_key_list(order), arena.sort_key_list(order));
    assert_eq!(copy.expr_as::<WindowExpr>(window), arena.expr_as::<WindowExpr>(window));
}

#[test]
fn standalone_arena_rejects_forward_operands_and_keeps_typed_nulls() {
    let mut arena = ExprArena::default();
    let null = arena.add_value(Value::Null);
    arena.add_expression(ConstantExpr { value: null }, LogicalType::BigInt);
    arena.validate().unwrap();
    arena.add_expression_at(
        CastExpr { input: 1, try_cast: false },
        LogicalType::BigInt,
        Span::new(0, 0),
    );
    let error = arena.validate().unwrap_err();
    assert!(error.message().contains("not behind it"), "{error}");
}

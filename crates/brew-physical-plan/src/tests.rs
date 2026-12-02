use brew_common::{Field, LogicalType};
use brew_expr::{ColumnBinding, Expr, ExprAccess, ExprArena};

use crate::{
    InputBindings, Operator, PhysicalNode, PhysicalPlan, Scan, Schema, SourceBinding, SourceId,
    TableReference,
};

fn layout(bindings: &[ColumnBinding]) -> Schema {
    Schema::new(
        bindings
            .iter()
            .map(|b| Field::new(format!("c{}", b.column), LogicalType::Integer))
            .collect(),
        bindings.to_vec(),
    )
    .expect("parallel fields and bindings")
}

#[test]
fn binding_views_are_operator_scoped_and_leave_the_logical_arena_intact() {
    let mut arena = ExprArena::default();
    let column = ColumnBinding::new(7, 1);
    let expr = arena.add_expr(Expr::Column(column), LogicalType::Integer);
    let first = layout(&[column, ColumnBinding::new(7, 0)]);
    let second = layout(&[ColumnBinding::new(7, 0), column]);
    let one = InputBindings::resolve(&arena, &[expr], &first).expect("first layout");
    let two = InputBindings::resolve(&arena, &[expr], &second).expect("second layout");
    assert_eq!(one.expressions(&arena).expr(expr), &Expr::Input(0));
    assert_eq!(two.expressions(&arena).expr(expr), &Expr::Input(1));
    assert_eq!(arena.expr(expr), &Expr::Column(column));
    assert!(!arena.has_input_slots());
}

#[test]
fn wrong_scope_and_wrong_type_are_rejected_before_preparation() {
    let mut arena = ExprArena::default();
    let column = arena.add_expr(Expr::Column(ColumnBinding::new(3, 0)), LogicalType::Integer);
    assert!(
        InputBindings::resolve(&arena, &[column], &layout(&[ColumnBinding::new(4, 0)])).is_err()
    );
    let wrong_type = Schema::numbered(vec![Field::new("c", LogicalType::BigInt)], 3);
    assert!(InputBindings::resolve(&arena, &[column], &wrong_type).is_err());
    let input = arena.add_expr(Expr::Input(0), LogicalType::Integer);
    assert!(InputBindings::resolve(&arena, &[input], &wrong_type).is_err());
}

#[test]
fn a_layout_rewrite_must_update_its_executable_slots() {
    let mut arena = ExprArena::default();
    let a = ColumnBinding::new(1, 0);
    let b = ColumnBinding::new(1, 1);
    let expr = arena.add_expr(Expr::Column(a), LogicalType::Integer);
    let inputs =
        InputBindings::resolve(&arena, &[expr], &layout(&[a, b])).expect("original layout");
    let scan = Operator {
        logical: 0,
        node: PhysicalNode::Scan(Scan {
            binding: SourceBinding { source: SourceId(0), columns: vec![Some(1), Some(0)] },
            table: TableReference {
                catalog: "memory".into(),
                schema: "main".into(),
                table: "t".into(),
            },
            index: 1,
            pruning: Vec::new(),
            needles: Vec::new(),
            predicate: None,
        }),
        output: layout(&[b, a]),
    };
    let project = Operator {
        logical: 1,
        node: PhysicalNode::Project { input: 0, exprs: vec![expr], inputs },
        output: Schema::numbered(vec![Field::new("a", LogicalType::Integer)], 2),
    };
    let error = PhysicalPlan::new(vec![scan, project], &arena).expect_err("stale input slot");
    assert!(error.message().contains("stale"), "{error}");
}

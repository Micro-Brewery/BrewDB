use brew_common::{Field, LogicalType};
use brew_expr::{ColumnBinding, ColumnExpr, ExprAccess, ExprArena, InputExpr};
use std::sync::Arc;

use crate::{InputBindings, Operator, Schema};
use crate::{PhysicalPlan, Project, Scan, SourceBinding, SourceId, TableReference};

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
    let expr = arena.add_expression(ColumnExpr::new(column), LogicalType::Integer);
    let first = layout(&[column, ColumnBinding::new(7, 0)]);
    let second = layout(&[ColumnBinding::new(7, 0), column]);
    let one = InputBindings::resolve(&arena, &[expr], &first).expect("first layout");
    let two = InputBindings::resolve(&arena, &[expr], &second).expect("second layout");
    assert_eq!(one.expressions(&arena).expr_as::<InputExpr>(expr), Some(&InputExpr::new(0)));
    assert_eq!(two.expressions(&arena).expr_as::<InputExpr>(expr), Some(&InputExpr::new(1)));
    assert_eq!(arena.expr_as::<ColumnExpr>(expr), Some(&ColumnExpr::new(column)));
    assert!(!arena.has_input_slots());
}

#[test]
fn wrong_scope_and_wrong_type_are_rejected_before_preparation() {
    let mut arena = ExprArena::default();
    let column =
        arena.add_expression(ColumnExpr::new(ColumnBinding::new(3, 0)), LogicalType::Integer);
    assert!(
        InputBindings::resolve(&arena, &[column], &layout(&[ColumnBinding::new(4, 0)])).is_err()
    );
    let wrong_type = Schema::numbered(vec![Field::new("c", LogicalType::BigInt)], 3);
    assert!(InputBindings::resolve(&arena, &[column], &wrong_type).is_err());
    let input = arena.add_expression(InputExpr::new(0), LogicalType::Integer);
    assert!(InputBindings::resolve(&arena, &[input], &wrong_type).is_err());
}

#[test]
fn a_layout_rewrite_must_update_its_executable_slots() {
    let mut arena = ExprArena::default();
    let a = ColumnBinding::new(1, 0);
    let b = ColumnBinding::new(1, 1);
    let expr = arena.add_expression(ColumnExpr::new(a), LogicalType::Integer);
    let inputs =
        InputBindings::resolve(&arena, &[expr], &layout(&[a, b])).expect("original layout");
    let scan = Operator {
        logical: 0,
        node: Arc::new(Scan {
            output: layout(&[b, a]),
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
    };
    let project = Operator {
        logical: 1,
        node: Arc::new(Project {
            input: 0,
            exprs: vec![expr],
            bindings: inputs,
            output: Schema::numbered(vec![Field::new("a", LogicalType::Integer)], 2),
            provided: scan.node.properties(),
        }),
    };
    let error = PhysicalPlan::new(vec![scan, project], &arena).expect_err("stale input slot");
    assert!(error.message().contains("stale"), "{error}");
}

#[test]
fn replacing_a_scan_layout_rebinds_downstream_projection_slots() {
    let mut arena = ExprArena::default();
    let a = ColumnBinding::new(1, 0);
    let b = ColumnBinding::new(1, 1);
    let expr = arena.add_expression(ColumnExpr::new(a), LogicalType::Integer);
    let scan = Scan {
        output: layout(&[a, b]),
        binding: SourceBinding { source: SourceId(0), columns: vec![Some(0), Some(1)] },
        table: TableReference {
            catalog: "memory".into(),
            schema: "main".into(),
            table: "t".into(),
        },
        index: 1,
        pruning: vec![],
        needles: vec![],
        predicate: None,
    };
    let project = Project {
        input: 0,
        exprs: vec![expr],
        bindings: InputBindings::resolve(&arena, &[expr], &scan.output).expect("bindings"),
        output: Schema::numbered(vec![Field::new("a", LogicalType::Integer)], 2),
        provided: crate::PhysicalOperator::properties(&scan),
    };
    let plan = PhysicalPlan::new(
        vec![
            Operator { logical: 0, node: Arc::new(scan) },
            Operator { logical: 1, node: Arc::new(project) },
        ],
        &arena,
    )
    .expect("plan");
    let rewritten = plan
        .rewrite(&arena, &mut |node, context| {
            if let Some(scan) = node.downcast_ref::<Scan>() {
                let mut scan = scan.clone();
                scan.output = layout(&[b, a]);
                scan.binding.columns = vec![Some(1), Some(0)];
                Ok(Arc::new(scan))
            } else {
                node.with_new_expressions(node.expressions(), context)
            }
        })
        .expect("rewrite");
    let project = rewritten.operators()[1].node.downcast_ref::<Project>().expect("project");
    assert_eq!(
        project.bindings.expressions(&arena).expr_as::<InputExpr>(expr),
        Some(&InputExpr::new(1))
    );
    let original = plan.operators()[1].node.downcast_ref::<Project>().expect("original");
    assert_eq!(
        original.bindings.expressions(&arena).expr_as::<InputExpr>(expr),
        Some(&InputExpr::new(0))
    );
    assert_eq!(arena.expr_as::<ColumnExpr>(expr), Some(&ColumnExpr::new(a)));
}

#[test]
fn forward_inputs_and_unreachable_operators_are_rejected() {
    let mut arena = ExprArena::default();
    let column = ColumnBinding::new(1, 0);
    let expr = arena.add_expression(ColumnExpr::new(column), LogicalType::Integer);
    let output = layout(&[column]);
    let scan = Scan {
        output: output.clone(),
        binding: SourceBinding { source: SourceId(0), columns: vec![Some(0)] },
        table: TableReference {
            catalog: "memory".into(),
            schema: "main".into(),
            table: "t".into(),
        },
        index: 1,
        pruning: vec![],
        needles: vec![],
        predicate: None,
    };
    let provided = crate::PhysicalOperator::properties(&scan);
    let source = Operator { logical: 0, node: Arc::new(scan) };
    let project = Operator {
        logical: 1,
        node: Arc::new(Project {
            input: 1,
            exprs: vec![expr],
            bindings: InputBindings::resolve(&arena, &[expr], &output).expect("binding"),
            output,
            provided,
        }),
    };
    let error = PhysicalPlan::new(vec![source.clone(), project], &arena).expect_err("self input");
    assert!(error.message().contains("forwards"), "{error}");
    let error =
        PhysicalPlan::new(vec![source.clone(), source], &arena).expect_err("unreachable source");
    assert!(error.message().contains("unreachable"), "{error}");
}

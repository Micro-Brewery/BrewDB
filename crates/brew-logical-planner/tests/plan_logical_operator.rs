//! The logical contract must also work for a relation outside the built-in type list.
use brew_common::{Error, LogicalType, Result, Span, Value};
use brew_logical_planner::{
    AggregateExpr, ColumnBinding, ColumnExpr, ExprRef, ExpressionScope, LogicalOperator, NodeRef,
    Plan,
};
use brew_logical_planner::{Dummy, Filter};
use std::fmt::{self, Write};

#[derive(Debug, Clone, PartialEq)]
struct Extension {
    input: Vec<NodeRef>,
    expression: ExprRef,
    label: String,
}

impl LogicalOperator for Extension {
    fn keyword(&self) -> &'static str {
        "Extension"
    }
    fn arity(&self) -> usize {
        self.input.len()
    }
    fn input(&self, position: usize) -> Option<NodeRef> {
        self.input.get(position).copied()
    }
    fn table_index(&self) -> Option<u32> {
        Some(9)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if inputs.len() != self.input.len() {
            return Err(Error::internal("Extension input count changed"));
        }
        self.input.copy_from_slice(inputs);
        Ok(())
    }
    fn validate(&self, plan: &Plan, _reference: NodeRef) -> Result<()> {
        if self.expression as usize >= plan.expr_count() {
            return Err(Error::internal("Extension expression is outside the arena"));
        }
        Ok(())
    }
    fn print(&self, _plan: &Plan, out: &mut dyn Write) -> fmt::Result {
        write!(out, " {} expression={}", self.label, self.expression)
    }
    fn visit_expressions(&self, _plan: &Plan, visit: &mut dyn FnMut(ExprRef, ExpressionScope)) {
        visit(self.expression, ExpressionScope::Scalar);
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut Plan,
        rewrite: &mut dyn FnMut(&mut Plan, ExprRef) -> ExprRef,
    ) {
        self.expression = rewrite(plan, self.expression);
    }
    fn output_columns(&self, plan: &Plan) -> Vec<(ColumnBinding, LogicalType)> {
        vec![(ColumnBinding::new(9, 0), plan.expr_type(self.expression).clone())]
    }
}

#[test]
fn extension_participates_in_traversal_rewrites_validation_and_explain() {
    let mut plan = Plan::new();
    let input = plan.root();
    let read =
        plan.add_expression(ColumnExpr { binding: ColumnBinding::new(0, 3) }, LogicalType::Integer);
    let span = Span::new(7, 19);
    let node = plan.add_node_at(
        Extension { input: vec![input], expression: read, label: "original".into() },
        span,
    );
    plan.set_root(node);
    plan.validate().unwrap();
    assert_eq!(plan.operator(node), format!("Extension original expression={read}"));
    assert!(plan.to_string().ends_with("  Dummy\n"));
    assert_eq!(
        plan.node(node).output_columns(&plan),
        vec![(ColumnBinding::new(9, 0), LogicalType::Integer)]
    );
    let mut columns = Vec::new();
    plan.subtree_columns(node, &mut |_, binding| columns.push(binding));
    assert_eq!(columns, [ColumnBinding::new(0, 3)]);
    let original = plan.clone();
    let replacement = plan.add_constant(Value::Integer(42));
    plan.rewrite_node_expressions(node, &mut |_, expr| {
        if expr == read { replacement } else { expr }
    });
    plan.node_mut(node).downcast_mut::<Extension>().unwrap().label.push_str(" changed");
    assert_eq!(plan.node_span(node), span);
    assert_eq!(original.node(node).downcast_ref::<Extension>().unwrap().expression, read);
    assert_eq!(original.node(node).downcast_ref::<Extension>().unwrap().label, "original");
    assert_eq!(plan.node(node).downcast_ref::<Extension>().unwrap().expression, replacement);
    plan.validate().unwrap();
    let other_input = plan.add_node(Dummy);
    // Replacing an input with a forward edge must still fail the common topological check.
    plan.node_mut(node).replace_inputs(&[other_input]).unwrap();
    assert!(plan.validate().unwrap_err().to_string().contains("not behind it"));
    assert!(plan.node_mut(node).replace_inputs(&[]).is_err());
}

#[test]
fn generic_validation_checks_expression_scope_for_extensions() {
    let mut plan = Plan::new();
    let name = plan.intern("count_star");
    let expression = plan.add_expression(
        AggregateExpr {
            name,
            args: brew_logical_planner::Slice::EMPTY,
            distinct: false,
            filter: None,
        },
        LogicalType::BigInt,
    );
    let node =
        plan.add_node(Extension { input: vec![plan.root()], expression, label: "invalid".into() });
    plan.set_root(node);
    assert!(plan.validate().unwrap_err().to_string().contains("aggregate outside"));
}

#[test]
fn replacements_keep_node_identity_and_span_across_concrete_types() {
    let mut plan = Plan::new();
    let input = plan.root();
    let predicate = plan.add_constant(Value::Boolean(true));
    let span = Span::new(2, 8);
    let node = plan.add_node_at(Filter { input, predicate }, span);
    plan.set_root(node);
    let count = plan.node_count();
    for _ in 0..1000 {
        plan.replace_node(
            node,
            Extension { input: vec![input], expression: predicate, label: "replacement".into() },
        );
        plan.replace_node(node, Filter { input, predicate });
    }
    assert_eq!(plan.root(), node);
    assert_eq!(plan.node_count(), count);
    assert_eq!(plan.node_span(node), span);
    plan.validate().unwrap();
}

#[test]
fn extensions_can_have_more_than_two_inputs_in_semantic_order() {
    let mut plan = Plan::new();
    let first = plan.root();
    let second = plan.add_node(Dummy);
    let third = plan.add_node(Dummy);
    let expression = plan.add_constant(Value::Integer(1));
    let root = plan.add_node(Extension {
        input: vec![first, second, third],
        expression,
        label: "three inputs".into(),
    });
    plan.set_root(root);
    assert_eq!(plan.node(root).inputs().collect::<Vec<_>>(), [first, second, third]);
    let old_inputs = plan.node(root).inputs();
    plan.node_mut(root).replace_inputs(&[third, first, second]).unwrap();
    assert_eq!(
        old_inputs.collect::<Vec<_>>(),
        [first, second, third],
        "a walk snapshots input identities"
    );
    assert_eq!(plan.node(root).inputs().collect::<Vec<_>>(), [third, first, second]);
    assert_eq!(plan.to_string().lines().filter(|line| *line == "  Dummy").count(), 3);
    plan.validate().unwrap();
}

#[test]
fn join_schemas_include_exactly_the_columns_the_join_kind_produces() {
    use brew_common::Field;
    use brew_logical_planner::Join;
    use brew_logical_planner::{BuildSide, JoinKind, Slice};
    let mut plan = Plan::new();
    let catalog = plan.intern("memory");
    let schema = plan.intern("main");
    let table = plan.intern("test");
    let left_fields = plan.add_fields(&[Field::new("key", LogicalType::Integer)]);
    let right_fields = plan.add_fields(&[
        Field::new("candidate", LogicalType::Integer),
        Field::new("mark", LogicalType::Boolean),
    ]);
    let left = plan.add_node(brew_logical_planner::TableScan::Catalog(
        brew_logical_planner::CatalogScan {
            catalog,
            schema,
            table,
            alias: table,
            index: 0,
            columns: left_fields,
        },
    ));
    let right = plan.add_node(brew_logical_planner::TableScan::Catalog(
        brew_logical_planner::CatalogScan {
            catalog,
            schema,
            table,
            alias: table,
            index: 1,
            columns: right_fields,
        },
    ));
    for kind in [
        JoinKind::Inner,
        JoinKind::Left,
        JoinKind::Right,
        JoinKind::Full,
        JoinKind::Single,
        JoinKind::Positional,
        JoinKind::Semi,
        JoinKind::Anti,
        JoinKind::Mark,
    ] {
        let root = plan.add_node(Join {
            left,
            right,
            kind,
            conditions: Slice::EMPTY,
            build: BuildSide::Right,
        });
        let mut expected = vec![(ColumnBinding::new(0, 0), LogicalType::Integer)];
        if !matches!(kind, JoinKind::Semi | JoinKind::Anti) {
            expected.extend([
                (ColumnBinding::new(1, 0), LogicalType::Integer),
                (ColumnBinding::new(1, 1), LogicalType::Boolean),
            ]);
        }
        assert_eq!(plan.node(root).output_columns(&plan), expected, "{kind:?}");
        plan.set_root(root);
        plan.validate().unwrap();
    }
}

#[test]
fn extensions_cannot_inherit_unproven_row_identity_or_uniqueness() {
    let mut plan = Plan::new();
    let expression = plan.add_constant(Value::Integer(1));
    let root =
        plan.add_node(Extension { input: vec![plan.root()], expression, label: "unproven".into() });
    plan.set_root(root);
    assert_eq!(
        brew_logical_planner::rids_of(&plan)[root as usize],
        brew_logical_planner::Carried::none()
    );
    assert_eq!(
        brew_logical_planner::keys_of(&plan)[root as usize],
        brew_logical_planner::Keys::unknown()
    );
}

//! An extension can use common passes without being added to each pass's type list.
use brew_common::{Error, Field, LogicalType, Result, Value};
use brew_logical_planner::Filter;
use brew_logical_planner::{
    ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ConstantExpr, ExprRef, ExpressionScope,
    LogicalOperator, NodeRef, Plan,
};
use std::fmt::{self, Write};

#[derive(Debug, Clone, PartialEq)]
struct Opaque {
    input: NodeRef,
    expression: ExprRef,
}

impl LogicalOperator for Opaque {
    fn keyword(&self) -> &'static str {
        "Opaque"
    }
    fn arity(&self) -> usize {
        1
    }
    fn input(&self, position: usize) -> Option<NodeRef> {
        (position == 0).then_some(self.input)
    }
    fn table_index(&self) -> Option<u32> {
        Some(42)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        let [input] = inputs else {
            return Err(Error::internal("Opaque needs one input"));
        };
        self.input = *input;
        Ok(())
    }
    fn validate(&self, plan: &Plan, _reference: NodeRef) -> Result<()> {
        if self.expression as usize >= plan.expr_count() {
            return Err(Error::internal("Opaque expression is outside its owning arena"));
        }
        Ok(())
    }
    fn print(&self, _plan: &Plan, out: &mut dyn Write) -> fmt::Result {
        write!(out, " expression={}", self.expression)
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
        vec![(ColumnBinding::new(42, 0), plan.expr_type(self.expression).clone())]
    }
}

#[test]
fn full_optimization_rewrites_extension_expressions_and_preserves_opaque_boundaries() {
    let mut plan = Plan::new();
    let catalog = plan.intern("memory");
    let schema = plan.intern("main");
    let table = plan.intern("input");
    let columns = plan.add_fields(&[
        Field::new("a", LogicalType::Integer),
        Field::new("b", LogicalType::Integer),
    ]);
    let input = plan.add_node(brew_logical_planner::TableScan::Catalog(
        brew_logical_planner::CatalogScan {
            catalog,
            schema,
            table,
            alias: table,
            index: 0,
            columns,
        },
    ));
    let first = plan.add_constant(Value::Integer(1));
    let second = plan.add_constant(Value::Integer(2));
    let expression = plan.add_expression(
        CompareExpr { op: CompareOp::Equal, left: first, right: second },
        LogicalType::Boolean,
    );
    let opaque = plan.add_node(Opaque { input, expression });
    let predicate = plan
        .add_expression(ColumnExpr { binding: ColumnBinding::new(42, 0) }, LogicalType::Boolean);
    let root = plan.add_node(Filter { input: opaque, predicate });
    plan.set_root(root);
    plan.validate().unwrap();

    brew_logical_planner::optimizer::optimize(&mut plan).unwrap();
    plan.validate().unwrap();
    let filter = plan
        .node(plan.root())
        .downcast_ref::<Filter>()
        .expect("the opaque predicate stays above its owner");
    let owner = plan
        .node(filter.input)
        .downcast_ref::<Opaque>()
        .expect("the extension remains in the plan");
    let Some(&ConstantExpr { value }) = plan.expr_as::<ConstantExpr>(owner.expression) else {
        panic!("the expression contract participates in constant folding");
    };
    assert_eq!(plan.value(value), &Value::Boolean(false));
    let get = plan.node(owner.input).catalog_scan().expect("the input remains a scan");
    assert_eq!(
        plan.field_list(get.columns).len(),
        2,
        "an unknown operator's input layout must not be narrowed"
    );
    assert!(plan.to_string().contains("Opaque expression="));
    let explained = brew_logical_planner::explain::explain(
        &plan,
        &brew_logical_planner::optimizer::pass::Context::new(),
    );
    assert!(explained.contains("Opaque"), "{explained}");
    let zone = brew_pgtypes::FixedZone::utc();
    let settings = brew_pgtypes::OutputSettings {
        date_format: brew_pgtypes::DateFormat::ISO_MDY,
        interval_style: brew_pgtypes::IntervalStyle::Postgres,
        extra_float_digits: 1,
        bytea_output: brew_pgtypes::ByteaOutput::Hex,
        time_zone: &zone,
    };
    let options = brew_logical_planner::explain::Options {
        format: brew_logical_planner::explain::Format::Json,
        verbose: true,
        ..Default::default()
    };
    let facts = brew_logical_planner::optimizer::estimate::Facts::new();
    let pg = brew_logical_planner::explain::pg::Explain {
        plan: &plan,
        facts: &facts,
        options: &options,
        settings: &settings,
        table: &|_, _, _| None,
        planning_ns: 0,
        run: None,
    }
    .render();
    assert!(pg.contains("Custom Scan") && pg.contains("Opaque"), "{pg}");
    let settled = plan.to_string();
    brew_logical_planner::optimizer::optimize(&mut plan).unwrap();
    assert_eq!(plan.to_string(), settled);
}

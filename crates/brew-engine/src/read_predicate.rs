//! Translate bound scans into the predicates checked at serializable commit.
use brew_catalog::{Catalog, QualifiedName};
use brew_common::{Field, Result, Value};
use brew_exec_vectorized::Schema;
use brew_logical_planner as logical;
use brew_logical_planner::{ExprRef, NodeRef, Plan};
use brew_txn::{ReadPredicate, Reads};
use brew_vector::{Chunk, Selection};
use std::sync::Arc;

/// The rows of a table a read picked: the columns the scan read, then the filters and projects the
/// plan put over the scan, from the scan up to the last filter.
#[derive(Debug)]
struct Picked {
    plan: Arc<Plan>,
    /// The table index the scan's columns bind against.
    index: u32,
    /// The columns the scan read.
    fields: Vec<Field>,
    steps: Vec<Step>,
}

#[derive(Debug, Clone)]
enum Step {
    /// Keeps the rows the predicate is true for.
    Keep(ExprRef),
    /// Works out new columns, bound against `index`.
    Make { index: u32, exprs: Vec<ExprRef> },
}

/// The reads of `plan`, one for each table it scans.
pub(crate) fn note(reads: &Reads, plan: &Plan, catalog: &Catalog, change: bool) {
    if !reads.noting() {
        return;
    }
    let mut scans = Vec::new();
    // UPDATE and DELETE project a flag as the last column. Only the flagged
    // rows participate in the change, even when the scan read the entire table.
    if change
        && let Some(logical::Project { input, exprs, .. }) =
            plan.node(plan.root()).downcast_ref::<logical::Project>().copied()
    {
        let above = plan.expr_list(exprs).last().map(|&flag| Step::Keep(flag));
        scans_of(plan, input, above.into_iter().collect(), &mut scans);
    } else {
        scans_of(plan, plan.root(), Vec::new(), &mut scans);
    }
    let mut shared: Option<Arc<Plan>> = None;
    'reading_loop: for (scan, mut above) in scans {
        let (catalog_name, schema, table, index, columns) = {
            let matched_relation = plan.node(scan);

            if let Some(logical::CatalogScan { catalog, schema, table, index, columns, .. }) =
                matched_relation.catalog_scan().copied()
            {
                (catalog, schema, table, Some(index), columns)
            } else if let Some(logical::TableFetch { catalog, schema, table, columns, .. }) =
                matched_relation.downcast_ref::<logical::TableFetch>().copied()
            {
                (catalog, schema, table, None, columns)
            } else {
                continue 'reading_loop;
            }
        };
        let name =
            QualifiedName::new(plan.string(catalog_name), plan.string(schema), plan.string(table));
        // A scan of something that is not a stored table, which a commit cannot change.
        let Ok(table) = catalog.table(&name) else { continue };
        let oid = table.oid();
        above.reverse();
        // What comes after the last filter picks no fewer rows than it does.
        let kept = above.iter().rposition(|step| matches!(step, Step::Keep(_)));
        match (index, kept) {
            (Some(index), Some(last)) => {
                above.truncate(last + 1);
                let plan = Arc::clone(shared.get_or_insert_with(|| Arc::new(plan.clone())));
                let fields = plan.field_list(columns).to_vec();
                reads.note_predicate(oid, Box::new(Picked { plan, index, fields, steps: above }))
            }
            _ => reads.note_table(oid),
        };
    }
}

/// Finds the scans under `node`, each with the filters and projects straight over it, outermost
/// first, in `above`.
fn scans_of(
    plan: &Plan,
    node: NodeRef,
    mut above: Vec<Step>,
    scans: &mut Vec<(NodeRef, Vec<Step>)>,
) {
    let relation = plan.node(node);
    if relation.catalog_scan().is_some() {
        scans.push((node, above));
    } else if let Some(logical::Filter { input, predicate }) =
        relation.downcast_ref::<logical::Filter>().copied()
    {
        above.push(Step::Keep(predicate));
        scans_of(plan, input, above, scans);
    } else if let Some(logical::Project { input, index, exprs, .. }) =
        relation.downcast_ref::<logical::Project>().copied()
    {
        above.push(Step::Make { index, exprs: plan.expr_list(exprs).to_vec() });
        scans_of(plan, input, above, scans);
    } else if let Some(logical::TableFetch { input, .. }) =
        relation.downcast_ref::<logical::TableFetch>().copied()
    {
        // Row identifiers alone cannot narrow the predicate on the fetched table.
        scans.push((node, Vec::new()));
        scans_of(plan, input, Vec::new(), scans);
    } else if let Some(logical::Consistent { reducer, .. }) =
        relation.downcast_ref::<logical::Consistent>().copied()
    {
        for leaf in &plan.reducer(reducer).leaves {
            scans_of(plan, leaf.input, Vec::new(), scans);
        }
    } else {
        for child in relation.inputs() {
            scans_of(plan, child, Vec::new(), scans);
        }
    }
}

impl ReadPredicate for Picked {
    fn fields(&self) -> &[Field] {
        &self.fields
    }
    /// The rows of `chunk`, which holds the scan's columns, that the filters keep, with the columns
    /// of the last of them. `None` when one of them fails on the rows.
    fn pick(&self, mut chunk: Chunk) -> Option<Chunk> {
        let mut schema = Schema::numbered(self.fields.clone(), self.index);
        for step in &self.steps {
            match step {
                Step::Keep(predicate) => {
                    let kept =
                        brew_exec_vectorized::evaluate(&self.plan, *predicate, &schema, &chunk)
                            .ok()?;
                    let selection = Selection::from_predicate(chunk.len(), |row| {
                        kept.value_at(row) == Value::Boolean(true)
                    });
                    chunk = chunk.compact(&selection).ok()?;
                }
                Step::Make { index, exprs } => {
                    let columns = exprs
                        .iter()
                        .map(|&expr| {
                            brew_exec_vectorized::evaluate(&self.plan, expr, &schema, &chunk)
                        })
                        .collect::<Result<Vec<_>>>()
                        .ok()?;
                    let fields = exprs
                        .iter()
                        .map(|&expr| Field::new(String::new(), self.plan.expr_type(expr).clone()))
                        .collect();
                    chunk = Chunk::with_rows(columns, chunk.len()).ok()?;
                    schema = Schema::numbered(fields, *index);
                }
            }
        }
        Some(chunk)
    }
}

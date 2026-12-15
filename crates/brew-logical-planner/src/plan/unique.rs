//! Which columns of a node's output are enough to tell its rows apart, and which are the same for
//! every row it produces.
//!
//! Four of the rewrites P1 asks for delete a node rather than adding one, and every one of them
//! needs the same sentence to be true before it is allowed to fire. A group by whose key already
//! tells the rows apart is a projection. A `DISTINCT` over rows that are already distinct is a
//! copy. A join to a table that contributes no column and matches exactly one row is nothing at
//! all. None of those are decisions about cost, so none of them may be made from an estimate: a
//! rewrite that is licensed by a guess does not produce a slow query, it produces a wrong answer.
//! That is what `docs/specs/stats/05-every-query.md` section 5.1.1 means by an enabling read, and this
//! module is where the evidence for one comes from.
//!
//! # Why it is here and not in the optimizer
//!
//! The same facts are consumed by several optimizer rules. Built-in relations have explicit
//! derivations; extension operators start with unknown uniqueness. A missing proof must refuse
//! a rewrite rather than infer a key from an operator's shape or name.
//!
//! # What a key is here
//!
//! A [`Keys`] is what is known about one node's output. It holds column sets, each of which is
//! enough on its own to tell any two rows apart, and it holds the columns that are the same in
//! every row. The empty set is a legal key and means the node produces at most one row, which is
//! what an ungrouped aggregate produces and is the strongest thing this can say.
//!
//! A key is the only functional dependency any of the four rewrites reads, because a key determines
//! every other column by definition, and a general dependency lattice would be a larger thing to
//! maintain for a caller that does not exist yet. The one dependency that pays for itself on its
//! own is the constant: `WHERE a = 1 GROUP BY a, b` groups by `b`, and knowing that `a` is fixed is
//! what says so. Constants are here for that reason and the lattice is not here for the opposite
//! one.
//!
//! # What it refuses to say
//!
//! Every answer here is one a rewrite may act on, so every case that is not obviously sound says
//! nothing instead of guessing. A scan has no keys, because this engine does not store a primary
//! key yet: `PRIMARY KEY` parses and the catalog does not keep it, so there is nothing to read and
//! a scan that claimed a key would be claiming one from the spelling of the DDL. A projection drops
//! a whole row key rather than trying to prove the projection is a permutation. An outer join keeps
//! nothing from the side that gets padded with nulls. Those are the places to come back to, and the
//! order to come back to them in is written on P1.

use crate as logical;
use std::collections::BTreeSet;

use crate::plan::tree::Plan;
use crate::plan::types::{Bound, JoinKind};
use crate::plan::{ExprRef, NodeRef, Slice};
use brew_expr::{
    ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ConjunctionExpr, ConjunctionOp, ConstantExpr,
};

/// What is known about telling one node's rows apart.
///
/// Empty means nothing is known, which is the answer for most leaves and is not the same as knowing
/// there are duplicates. Every field is a claim that a rewrite may act on, so absence is always the
/// safe direction.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Keys {
    /// Column sets, each of which tells any two rows of this node apart on its own.
    ///
    /// Sorted and deduplicated, and no set in here contains another, so a caller that wants the
    /// cheapest key can take the shortest and a caller that wants to know whether its own columns
    /// cover one can test each in turn.
    sets: Vec<Vec<ColumnBinding>>,
    /// Whether the whole output row, whatever its columns are, tells the rows apart.
    ///
    /// A `DISTINCT` and a `UNION` say this and neither of them can say which columns those are
    /// without the caller working out the node's output, which is a walk this analysis does not
    /// need for anything else.
    row: bool,
    /// Columns that hold the same value in every row this node produces.
    ///
    /// A key that contains one of these is a key without it, which is the whole reason to carry
    /// them.
    constants: BTreeSet<ColumnBinding>,
}

impl Keys {
    /// Nothing known.
    #[must_use]
    pub fn unknown() -> Self {
        Self::default()
    }

    /// At most one row, which is the empty key.
    #[must_use]
    pub fn single() -> Self {
        Self { sets: vec![Vec::new()], row: true, constants: BTreeSet::new() }
    }

    /// One key, from the columns given.
    #[must_use]
    pub fn of(columns: impl IntoIterator<Item = ColumnBinding>) -> Self {
        let mut keys = Self::default();
        keys.add(columns.into_iter().collect());
        keys
    }

    /// The whole row and nothing more particular than that.
    #[must_use]
    pub fn whole_row() -> Self {
        Self { sets: Vec::new(), row: true, constants: BTreeSet::new() }
    }

    /// The key sets, shortest first.
    #[must_use]
    pub fn sets(&self) -> &[Vec<ColumnBinding>] {
        &self.sets
    }

    /// Whether the whole output row is known to be a key.
    #[must_use]
    pub const fn row(&self) -> bool {
        self.row
    }

    /// The columns that are the same in every row.
    pub fn constants(&self) -> impl Iterator<Item = ColumnBinding> + '_ {
        self.constants.iter().copied()
    }

    /// Whether anything at all is known.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sets.is_empty() && !self.row && self.constants.is_empty()
    }

    /// Whether this node produces at most one row.
    ///
    /// The empty set being a key is exactly that statement, since two rows would have to differ
    /// somewhere in it and there is nowhere.
    #[must_use]
    pub fn at_most_one_row(&self) -> bool {
        self.sets.first().is_some_and(Vec::is_empty)
    }

    /// Whether the given columns contain a key, which is what licenses dropping a duplicate
    /// eliminating node above them.
    ///
    /// The constants are taken off both sides first, because a caller grouping by a column that is
    /// fixed is grouping by one column fewer and a key that mentions a fixed column needs one
    /// column fewer to be covered.
    #[must_use]
    pub fn covers(&self, columns: &[ColumnBinding]) -> bool {
        let held: BTreeSet<ColumnBinding> =
            columns.iter().copied().filter(|column| !self.constants.contains(column)).collect();
        self.sets.iter().any(|set| set.iter().all(|column| held.contains(column)))
    }

    /// Record a key, keeping the list minimal.
    ///
    /// A set that contains a key already here says nothing new, and a set that is contained by one
    /// already here replaces it. Without that the product rule below would grow the list by a
    /// factor on every join and the shortest key would stop being the first one.
    fn add(&mut self, mut columns: Vec<ColumnBinding>) {
        columns.sort_unstable();
        columns.dedup();
        columns.retain(|column| !self.constants.contains(column));
        if self.sets.iter().any(|set| set.iter().all(|column| columns.contains(column))) {
            return;
        }
        self.sets.retain(|set| !columns.iter().all(|column| set.contains(column)));
        self.sets.push(columns);
        self.sets.sort_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
    }

    /// Record a column that holds the same value in every row.
    fn fix(&mut self, column: ColumnBinding) {
        if !self.constants.insert(column) {
            return;
        }
        let sets = std::mem::take(&mut self.sets);
        for set in sets {
            self.add(set);
        }
    }

    /// The keys of a row made by putting a row of this beside a row of that.
    ///
    /// One key from each side, since two output rows that agree on both halves came from the same
    /// pair. This is the only rule that multiplies, which is why [`Keys::add`] keeps the list
    /// minimal rather than letting a five way join carry thirty two of them.
    fn product(&self, other: &Self) -> Self {
        let mut keys = Self::default();
        for column in self.constants.iter().chain(other.constants.iter()) {
            keys.constants.insert(*column);
        }
        for left in &self.sets {
            for right in &other.sets {
                let mut both = left.clone();
                both.extend(right.iter().copied());
                keys.add(both);
            }
        }
        keys
    }
}

/// What is known about every node of a plan, indexed by [`NodeRef`].
///
/// One walk rather than a call per node, because every rule reads its inputs and a caller asking
/// about the root would otherwise walk the plan once per question.
#[must_use]
pub fn keys_of(plan: &Plan) -> Vec<Keys> {
    let mut known = vec![Keys::unknown(); plan.node_count()];
    let mut order = Vec::with_capacity(plan.node_count());
    postorder(plan, plan.root(), &mut order);
    for node in order {
        known[node as usize] = compute(plan, node, &known);
    }
    known
}

/// The nodes under a root, children before parents, so one pass can read what it depends on.
fn postorder(plan: &Plan, at: NodeRef, out: &mut Vec<NodeRef>) {
    for child in plan.node(at).inputs() {
        postorder(plan, child, out);
    }
    out.push(at);
}

/// What one node's output is known to be keyed by, given what its inputs are.
fn compute(plan: &Plan, at: NodeRef, known: &[Keys]) -> Keys {
    struct UniqueVisitor<'a> {
        plan: &'a Plan,
        known: &'a [Keys],
        out: Keys,
    }
    impl UniqueVisitor<'_> {
        fn below(&self, node: NodeRef) -> Keys {
            self.known[node as usize].clone()
        }
    }
    impl crate::operators::LogicalOperatorVisitor for UniqueVisitor<'_> {
        fn visit_dummy(&mut self, _: &logical::Dummy) {
            self.out = Keys::single();
        }
        fn visit_explain(&mut self, op: &logical::Explain) {
            self.out = if op.is_single_row() { Keys::single() } else { Keys::unknown() };
        }
        fn visit_aggregate(&mut self, op: &logical::Aggregate) {
            let source = self.below(op.input);
            let mut keys = Keys::default();
            for (position, expr) in self.plan.expr_list(op.groups).iter().enumerate() {
                let Some(&ColumnExpr { binding }) = self.plan.expr_as::<ColumnExpr>(*expr) else {
                    continue;
                };
                if source.constants.contains(&binding) {
                    keys.constants.insert(ColumnBinding::new(op.index, at_most_u32(position)));
                }
            }
            keys.add(
                (0..len(self.plan, op.groups))
                    .map(|position| ColumnBinding::new(op.index, position))
                    .collect(),
            );
            self.out = keys;
        }
        fn visit_distinct(&mut self, op: &logical::Distinct) {
            let mut keys = self.below(op.input);
            if op.on.len == 0 {
                keys.row = true;
                self.out = keys;
                return;
            }
            let exprs = self.plan.expr_list(op.on);
            let mut columns = Vec::with_capacity(exprs.len());
            for expr in exprs {
                let Some(&ColumnExpr { binding }) = self.plan.expr_as::<ColumnExpr>(*expr) else {
                    self.out = keys;
                    return;
                };
                columns.push(binding);
            }
            keys.add(columns);
            self.out = keys;
        }
        fn visit_set_op(&mut self, op: &logical::SetOp) {
            self.out = if op.all { Keys::unknown() } else { Keys::whole_row() };
        }
        fn visit_recursive_cte(&mut self, op: &logical::RecursiveCte) {
            self.out = if op.all { Keys::unknown() } else { Keys::whole_row() };
        }
        fn visit_filter(&mut self, op: &logical::Filter) {
            let mut keys = self.below(op.input);
            for column in fixed(self.plan, op.predicate) {
                keys.fix(column);
            }
            self.out = keys;
        }
        fn visit_sort(&mut self, op: &logical::Sort) {
            self.out = self.below(op.input);
        }
        fn visit_window(&mut self, op: &logical::Window) {
            self.out = self.below(op.input);
        }
        fn visit_limit(&mut self, op: &logical::Limit) {
            self.out = match op.count {
                Bound::Rows(0 | 1) => Keys::single(),
                Bound::All | Bound::Rows(_) | Bound::Read(_) => self.below(op.input),
            };
        }
        fn visit_limit_percent(&mut self, op: &logical::LimitPercent) {
            self.out = self.below(op.input);
        }
        fn visit_limit_ties(&mut self, op: &logical::LimitTies) {
            self.out = self.below(op.input);
        }
        fn visit_top_n(&mut self, op: &logical::TopN) {
            self.out = if op.count <= 1 { Keys::single() } else { self.below(op.input) };
        }
        fn visit_project(&mut self, op: &logical::Project) {
            let mut moved = Vec::new();
            for (position, expr) in self.plan.expr_list(op.exprs).iter().enumerate() {
                if let Some(&ColumnExpr { binding }) = self.plan.expr_as::<ColumnExpr>(*expr) {
                    moved.push((binding, ColumnBinding::new(op.index, at_most_u32(position))));
                }
            }
            let source = self.below(op.input);
            let mut keys = Keys::default();
            for (from, to) in &moved {
                if source.constants.contains(from) {
                    keys.constants.insert(*to);
                }
            }
            for set in &source.sets {
                let mut mapped = Vec::with_capacity(set.len());
                for column in set {
                    let Some((_, to)) = moved.iter().find(|(from, _)| from == column) else {
                        mapped.clear();
                        break;
                    };
                    mapped.push(*to);
                }
                if mapped.len() == set.len() {
                    keys.add(mapped);
                }
            }
            self.out = keys;
        }
        fn visit_join(&mut self, op: &logical::Join) {
            self.out = match op.kind {
                JoinKind::Inner | JoinKind::Positional => {
                    let (left, right) = (self.below(op.left), self.below(op.right));
                    let mut keys = left.product(&right);
                    for (from, onto) in [(&left, &right), (&right, &left)] {
                        if onto.covers(&equated(self.plan, op.conditions)) {
                            for set in &from.sets {
                                keys.add(set.clone());
                            }
                        }
                    }
                    keys
                }
                JoinKind::Semi | JoinKind::Anti | JoinKind::Mark | JoinKind::Single => {
                    self.below(op.left)
                }
                JoinKind::Left | JoinKind::Right | JoinKind::Full => Keys::unknown(),
            };
        }
        fn visit_link_join(&mut self, op: &logical::LinkJoin) {
            self.out = match op.kind {
                JoinKind::Inner => {
                    let (child, parent) = (self.below(op.child), self.below(op.parent));
                    let mut keys = child.product(&parent);
                    for (from, onto) in [(&child, &parent), (&parent, &child)] {
                        if onto.covers(&equated(self.plan, op.conditions)) {
                            for set in &from.sets {
                                keys.add(set.clone());
                            }
                        }
                    }
                    keys
                }
                JoinKind::Semi | JoinKind::Anti => self.below(op.child),
                JoinKind::Left
                | JoinKind::Right
                | JoinKind::Full
                | JoinKind::Mark
                | JoinKind::Single
                | JoinKind::Positional => Keys::unknown(),
            };
        }
        fn visit_cross_product(&mut self, op: &logical::CrossProduct) {
            self.out = self.below(op.left).product(&self.below(op.right));
        }
        fn visit_materialized_cte(&mut self, op: &logical::MaterializedCte) {
            self.out = self.below(op.body);
        }
        fn visit_table_scan(&mut self, _: &logical::TableScan) {}
        fn visit_insert(&mut self, op: &logical::Insert) {
            self.visit_extension(op);
        }
        fn visit_chunk_scan(&mut self, op: &logical::ChunkScan) {
            self.visit_extension(op);
        }
        fn visit_values(&mut self, _: &logical::Values) {}
        fn visit_consistent(&mut self, _: &logical::Consistent) {}
        fn visit_dependent_join(&mut self, _: &logical::DependentJoin) {}
        fn visit_lateral_function(&mut self, _: &logical::LateralFunction) {}
        fn visit_cte_scan(&mut self, _: &logical::CteScan) {}
        fn visit_fetch(&mut self, _: &logical::Fetch) {}
        fn visit_table_fetch(&mut self, _: &logical::TableFetch) {}
        fn visit_extension(&mut self, _: &dyn crate::LogicalOperator) {}
    }
    let mut visitor = UniqueVisitor { plan, known, out: Keys::unknown() };
    plan.node(at).accept(&mut visitor);
    visitor.out
}

/// The columns an equality condition holds against the other side.
///
/// For the question of whether one side of a join is met at most once, what matters is which of
/// that side's columns the condition pins down. Both sides' columns come back in one list, which is
/// what [`Keys::covers`] wants since it is asking whether a key is contained rather than which side
/// each column came from. A condition that is not an equality between two
/// columns pins nothing, and a list that is missing one of the columns a key needs is a list that
/// fails [`Keys::covers`], which is the answer wanted.
fn equated(plan: &Plan, conditions: Slice) -> Vec<ColumnBinding> {
    let mut found = Vec::new();
    for condition in plan.expr_list(conditions) {
        let Some(&CompareExpr { op: CompareOp::Equal, left, right }) =
            plan.expr_as::<CompareExpr>(*condition)
        else {
            continue;
        };
        for side in [left, right] {
            if let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(side) {
                found.push(binding);
            }
        }
    }
    found
}

/// The columns a predicate holds equal to something that is the same in every row.
///
/// Only through `AND`, since a column is fixed by one arm of an `OR` and free in the other. Only
/// against a constant, since a column equal to another column is two columns that vary together
/// rather than one that does not vary.
fn fixed(plan: &Plan, predicate: ExprRef) -> Vec<ColumnBinding> {
    let mut found = Vec::new();
    collect_fixed(plan, predicate, &mut found);
    found
}

/// The walk behind [`fixed`].
fn collect_fixed(plan: &Plan, predicate: ExprRef, found: &mut Vec<ColumnBinding>) {
    if let Some(&ConjunctionExpr { op: ConjunctionOp::And, children }) =
        plan.expr_as::<ConjunctionExpr>(predicate)
    {
        for child in plan.expr_list(children) {
            collect_fixed(plan, *child, found);
        }
    } else if let Some(&CompareExpr {
        op: CompareOp::Equal | CompareOp::NotDistinctFrom,
        left,
        right,
    }) = plan.expr_as::<CompareExpr>(predicate)
    {
        for (column, other) in [(left, right), (right, left)] {
            if let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(column)
                && plan.is_expr::<ConstantExpr>(other)
            {
                found.push(binding);
            }
        }
    }
}

/// How many expressions a slice holds.
fn len(plan: &Plan, slice: Slice) -> u32 {
    at_most_u32(plan.expr_list(slice).len())
}

/// A position as the width a binding wants, clamped rather than wrapped.
fn at_most_u32(position: usize) -> u32 {
    u32::try_from(position).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use crate as logical;
    use brew_common::{Field, LogicalType, Value};

    use super::{Keys, keys_of};
    use crate::plan::tree::Plan;
    use crate::plan::types::{Bound, JoinKind};
    use brew_expr::{ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ConjunctionExpr};

    /// A scan of two integer columns bound against `index`.
    fn scan(plan: &mut Plan, index: u32) -> u32 {
        let columns = plan.add_fields(&[
            Field::new("a", LogicalType::Integer),
            Field::new("b", LogicalType::Integer),
        ]);
        let name = plan.intern("t");
        plan.add_node(logical::TableScan::Catalog(logical::CatalogScan {
            catalog: name,
            schema: name,
            table: name,
            alias: name,
            index,
            columns,
        }))
    }

    /// A column reference of integer type.
    fn column(plan: &mut Plan, table: u32, position: u32) -> u32 {
        plan.add_expression(
            ColumnExpr { binding: ColumnBinding::new(table, position) },
            LogicalType::Integer,
        )
    }

    /// What the root of a plan is keyed by.
    fn root(plan: &Plan) -> Keys {
        keys_of(plan)[plan.root() as usize].clone()
    }

    #[test]
    fn a_group_by_is_keyed_by_what_it_grouped_on() {
        // This is the one that pays for the module. A group by produces one row per value of its
        // key, which is the definition of grouping and not an estimate of anything.
        let mut plan = Plan::new();
        let input = scan(&mut plan, 0);
        let group = column(&mut plan, 0, 0);
        let groups = plan.add_expr_list(&[group]);
        let empty = plan.add_expr_list(&[]);
        let node = plan.add_node(logical::Aggregate { input, index: 1, groups, aggregates: empty });
        plan.set_root(node);
        assert_eq!(root(&plan).sets(), [vec![ColumnBinding::new(1, 0)]]);
    }

    #[test]
    fn an_ungrouped_aggregate_produces_one_row_and_says_so_with_the_empty_key() {
        // Not a special case in the code. An ungrouped aggregate groups by nothing, the key is the
        // empty set, and two rows that agree everywhere in the empty set are the same row.
        let mut plan = Plan::new();
        let input = scan(&mut plan, 0);
        let empty = plan.add_expr_list(&[]);
        let node =
            plan.add_node(logical::Aggregate { input, index: 1, groups: empty, aggregates: empty });
        plan.set_root(node);
        assert!(root(&plan).at_most_one_row());
    }

    #[test]
    fn a_scan_claims_nothing_because_nothing_stores_a_primary_key() {
        let mut plan = Plan::new();
        let node = scan(&mut plan, 0);
        plan.set_root(node);
        assert!(root(&plan).is_empty());
    }

    #[test]
    fn a_column_held_equal_to_a_literal_comes_out_of_the_key_it_was_in() {
        // Group by `a, b` and the pair is the key. Filter to `a = 1` and `b` alone is the key,
        // because there is one value of `a` left and a pair that differs only in a column with one
        // value is not a pair. Filter both and there is at most one row. This is the functional
        // dependency the four rewrites actually read, and it is the reason constants are here.
        let mut plan = Plan::new();
        let input = scan(&mut plan, 0);
        let a = column(&mut plan, 0, 0);
        let b = column(&mut plan, 0, 1);
        let groups = plan.add_expr_list(&[a, b]);
        let empty = plan.add_expr_list(&[]);
        let agg = plan.add_node(logical::Aggregate { input, index: 1, groups, aggregates: empty });
        let left = column(&mut plan, 1, 0);
        let one = plan.add_constant(Value::Integer(1));
        let predicate = plan.add_expression(
            CompareExpr { op: CompareOp::Equal, left, right: one },
            LogicalType::Boolean,
        );
        let filter = plan.add_node(logical::Filter { input: agg, predicate });
        plan.set_root(filter);
        let all = keys_of(&plan);
        assert_eq!(
            all[agg as usize].sets(),
            [vec![ColumnBinding::new(1, 0), ColumnBinding::new(1, 1)]]
        );
        let keys = all[filter as usize].clone();
        assert_eq!(keys.constants().collect::<Vec<_>>(), [ColumnBinding::new(1, 0)]);
        assert_eq!(keys.sets(), [vec![ColumnBinding::new(1, 1)]]);
        assert!(keys.covers(&[ColumnBinding::new(1, 0), ColumnBinding::new(1, 1)]));
        assert!(!keys.at_most_one_row());
    }

    #[test]
    fn a_group_by_on_a_column_the_filter_under_it_fixed_produces_one_row() {
        // `WHERE a = 1 GROUP BY a` is one group, and it is one group for a reason the analysis can
        // see rather than for a reason somebody has to spot. This is the constant crossing a node
        // boundary, which is the half of it that is easy to forget to write.
        let mut plan = Plan::new();
        let input = scan(&mut plan, 0);
        let left = column(&mut plan, 0, 0);
        let one = plan.add_constant(Value::Integer(1));
        let predicate = plan.add_expression(
            CompareExpr { op: CompareOp::Equal, left, right: one },
            LogicalType::Boolean,
        );
        let filter = plan.add_node(logical::Filter { input, predicate });
        let group = column(&mut plan, 0, 0);
        let groups = plan.add_expr_list(&[group]);
        let empty = plan.add_expr_list(&[]);
        let node = plan.add_node(logical::Aggregate {
            input: filter,
            index: 1,
            groups,
            aggregates: empty,
        });
        plan.set_root(node);
        assert!(root(&plan).at_most_one_row());
    }

    #[test]
    fn a_predicate_that_fixes_every_column_of_a_key_leaves_at_most_one_row() {
        let mut plan = Plan::new();
        let input = scan(&mut plan, 0);
        let a = column(&mut plan, 0, 0);
        let groups = plan.add_expr_list(&[a]);
        let empty = plan.add_expr_list(&[]);
        let agg = plan.add_node(logical::Aggregate { input, index: 1, groups, aggregates: empty });
        let left = column(&mut plan, 1, 0);
        let one = plan.add_constant(Value::Integer(1));
        let predicate = plan.add_expression(
            CompareExpr { op: CompareOp::Equal, left, right: one },
            LogicalType::Boolean,
        );
        let filter = plan.add_node(logical::Filter { input: agg, predicate });
        plan.set_root(filter);
        assert!(root(&plan).at_most_one_row());
    }

    #[test]
    fn an_or_fixes_nothing_because_a_column_is_pinned_by_one_arm_and_free_in_the_other() {
        let mut plan = Plan::new();
        let input = scan(&mut plan, 0);
        let a = column(&mut plan, 0, 0);
        let groups = plan.add_expr_list(&[a]);
        let empty = plan.add_expr_list(&[]);
        let agg = plan.add_node(logical::Aggregate { input, index: 1, groups, aggregates: empty });
        let mut arms = Vec::new();
        for value in [1i32, 2] {
            let left = column(&mut plan, 1, 0);
            let literal = plan.add_constant(Value::Integer(value));
            arms.push(plan.add_expression(
                CompareExpr { op: CompareOp::Equal, left, right: literal },
                LogicalType::Boolean,
            ));
        }
        let children = plan.add_expr_list(&arms);
        let predicate = plan.add_expression(
            ConjunctionExpr { op: crate::plan::ConjunctionOp::Or, children },
            LogicalType::Boolean,
        );
        let filter = plan.add_node(logical::Filter { input: agg, predicate });
        plan.set_root(filter);
        let keys = root(&plan);
        assert_eq!(keys.constants().count(), 0);
        assert!(!keys.at_most_one_row());
    }

    #[test]
    fn a_projection_carries_a_key_through_and_drops_one_it_did_not_pass_on() {
        // The key of the group by is column zero of index one. A projection that passes it through
        // renames it and keeps it. A projection that keeps only the aggregate loses it, and losing
        // it is the right answer rather than a gap.
        for (kept, expected) in [(0u32, 1usize), (1, 0)] {
            let mut plan = Plan::new();
            let input = scan(&mut plan, 0);
            let group = column(&mut plan, 0, 0);
            let groups = plan.add_expr_list(&[group]);
            let empty = plan.add_expr_list(&[]);
            let agg =
                plan.add_node(logical::Aggregate { input, index: 1, groups, aggregates: empty });
            let passed = column(&mut plan, 1, kept);
            let exprs = plan.add_expr_list(&[passed]);
            let name = plan.intern("x");
            let names = plan.add_name_list(&[name]);
            let node = plan.add_node(logical::Project { input: agg, index: 2, exprs, names });
            plan.set_root(node);
            assert_eq!(root(&plan).sets().len(), expected, "keeping column {kept}");
        }
    }

    #[test]
    fn a_join_onto_a_key_keeps_the_other_sides_keys_on_their_own() {
        // The right side is grouped by its column zero and the condition is an equality onto it, so
        // each left row meets at most one right row and a key of the left is still a key of the
        // join. Without that rule the only key would be both sides' together, which is what
        // licenses nothing.
        let mut plan = Plan::new();
        let left_scan = scan(&mut plan, 0);
        let left_group = column(&mut plan, 0, 0);
        let left_groups = plan.add_expr_list(&[left_group]);
        let empty = plan.add_expr_list(&[]);
        let left = plan.add_node(logical::Aggregate {
            input: left_scan,
            index: 1,
            groups: left_groups,
            aggregates: empty,
        });
        let right_scan = scan(&mut plan, 2);
        let right_group = column(&mut plan, 2, 0);
        let right_groups = plan.add_expr_list(&[right_group]);
        let right = plan.add_node(logical::Aggregate {
            input: right_scan,
            index: 3,
            groups: right_groups,
            aggregates: empty,
        });
        let on_left = column(&mut plan, 1, 0);
        let on_right = column(&mut plan, 3, 0);
        let condition = plan.add_expression(
            CompareExpr { op: CompareOp::Equal, left: on_left, right: on_right },
            LogicalType::Boolean,
        );
        let conditions = plan.add_expr_list(&[condition]);
        let node = plan.add_node(logical::Join {
            left,
            right,
            kind: JoinKind::Inner,
            conditions,
            build: crate::plan::types::BuildSide::Right,
        });
        plan.set_root(node);
        let keys = root(&plan);
        assert!(keys.covers(&[ColumnBinding::new(1, 0)]), "{keys:?}");
        assert!(keys.covers(&[ColumnBinding::new(3, 0)]), "{keys:?}");
    }

    #[test]
    fn an_outer_join_keeps_nothing_because_two_padded_rows_agree_where_the_key_was() {
        let mut plan = Plan::new();
        let left_scan = scan(&mut plan, 0);
        let group = column(&mut plan, 0, 0);
        let groups = plan.add_expr_list(&[group]);
        let empty = plan.add_expr_list(&[]);
        let left = plan.add_node(logical::Aggregate {
            input: left_scan,
            index: 1,
            groups,
            aggregates: empty,
        });
        let right = scan(&mut plan, 2);
        let node = plan.add_node(logical::Join {
            left,
            right,
            kind: JoinKind::Left,
            conditions: empty,
            build: crate::plan::types::BuildSide::Right,
        });
        plan.set_root(node);
        assert!(root(&plan).is_empty());
    }

    #[test]
    fn a_distinct_keys_the_whole_row_and_a_union_all_keys_nothing() {
        let mut plan = Plan::new();
        let input = scan(&mut plan, 0);
        let empty = plan.add_expr_list(&[]);
        let node = plan.add_node(logical::Distinct { input, on: empty });
        plan.set_root(node);
        assert!(root(&plan).row());

        let mut plan = Plan::new();
        let left = scan(&mut plan, 0);
        let right = scan(&mut plan, 1);
        let node = plan.add_node(logical::SetOp {
            left,
            right,
            kind: crate::plan::types::SetOpKind::Union,
            all: true,
            index: 2,
        });
        plan.set_root(node);
        assert!(root(&plan).is_empty());
    }

    #[test]
    fn a_limit_of_one_row_is_one_row_whatever_was_underneath_it() {
        let mut plan = Plan::new();
        let input = scan(&mut plan, 0);
        let node =
            plan.add_node(logical::Limit { input, count: Bound::Rows(1), offset: Bound::Rows(0) });
        plan.set_root(node);
        assert!(root(&plan).at_most_one_row());
    }
}

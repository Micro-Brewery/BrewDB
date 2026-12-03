//! Validation of each concrete logical relation against its owning pools.

use super::*;
use crate::LogicalOperator;

impl Plan {
    pub(crate) fn validate_get(&self, node: &logical::Get, reference: NodeRef) -> Result<()> {
        let logical::Get { catalog, schema, table, alias, columns, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            for name in [catalog, schema, table, alias] {
                if name as usize >= self.expressions.string_count() {
                    return fail("names a string that is not in the table");
                }
            }
            self.checked_field_list(columns, reference)?;
        }
        Ok(())
    }
    pub(crate) fn validate_dummy(&self, _node: &logical::Dummy, _reference: NodeRef) -> Result<()> {
        {}
        Ok(())
    }
    pub(crate) fn validate_values(&self, node: &logical::Values, reference: NodeRef) -> Result<()> {
        let logical::Values { columns, rows, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            let width = self.checked_field_list(columns, reference)?.len();
            let end = rows.start as usize + rows.len as usize;
            if end > self.rows.len() {
                return fail("names a row run that is not in the pool");
            }
            for row in self.row_list(rows) {
                if self.checked_expr_list(*row, reference)?.len() != width {
                    return fail("has a row whose length is not the number of columns");
                }
            }
        }
        Ok(())
    }
    pub(crate) fn validate_table_function(
        &self,
        node: &logical::TableFunction,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::TableFunction { function, args, options, settings, columns, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            if function as usize >= self.expressions.string_count() {
                return fail("names a string that is not in the table");
            }
            self.checked_field_list(columns, reference)?;
            self.checked_expr_list(args, reference)?;
            if self.checked_expr_list(settings, reference)?.len() != options.len as usize {
                return fail("has a named parameter with no value or a value with no name");
            }
            let end = options.start as usize + options.len as usize;
            if end > self.expressions.name_count() {
                return fail("names a name run that is not in the pool");
            }
            for &name in self.name_list(options) {
                if name as usize >= self.expressions.string_count() {
                    return fail("names a parameter that is not in the string table");
                }
            }
        }
        Ok(())
    }
    pub(crate) fn validate_lateral_function(
        &self,
        node: &logical::LateralFunction,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::LateralFunction { function, args, options, settings, columns, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            if function as usize >= self.expressions.string_count() {
                return fail("names a string that is not in the table");
            }
            self.checked_field_list(columns, reference)?;
            self.checked_expr_list(args, reference)?;
            if self.checked_expr_list(settings, reference)?.len() != options.len as usize {
                return fail("has a named parameter with no value or a value with no name");
            }
            let end = options.start as usize + options.len as usize;
            if end > self.expressions.name_count() {
                return fail("names a name run that is not in the pool");
            }
            for &name in self.name_list(options) {
                if name as usize >= self.expressions.string_count() {
                    return fail("names a parameter that is not in the string table");
                }
            }
        }
        Ok(())
    }
    pub(crate) fn validate_filter(&self, node: &logical::Filter, reference: NodeRef) -> Result<()> {
        let logical::Filter { predicate, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            self.checked_expr(predicate, reference)?;
            if *self.expr_type(predicate) != LogicalType::Boolean {
                return fail("filters on an expression that is not BOOLEAN");
            }
        }
        Ok(())
    }
    pub(crate) fn validate_project(
        &self,
        node: &logical::Project,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::Project { exprs, names, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            let count = self.checked_expr_list(exprs, reference)?.len();
            let end = names.start as usize + names.len as usize;
            if end > self.expressions.name_count() {
                return fail("names a name run that is not in the pool");
            }
            if self.name_list(names).len() != count {
                return fail("has a different number of names and expressions");
            }
            for &name in self.name_list(names) {
                if name as usize >= self.expressions.string_count() {
                    return fail("names an output name that is not in the string table");
                }
            }
        }
        Ok(())
    }
    pub(crate) fn validate_aggregate(
        &self,
        node: &logical::Aggregate,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::Aggregate { groups, aggregates, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            for &group in self.checked_expr_list(groups, reference)? {
                if matches!(self.expr(group), Expr::Aggregate { .. }) {
                    return fail("groups by an aggregate");
                }
            }
            for &aggregate in self.checked_expr_list(aggregates, reference)? {
                if !matches!(self.expr(aggregate), Expr::Aggregate { .. }) {
                    return fail("has something in its aggregate list that is not an aggregate");
                }
            }
        }
        Ok(())
    }
    pub(crate) fn validate_window(&self, node: &logical::Window, reference: NodeRef) -> Result<()> {
        let logical::Window { partition, order, frame, expressions, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            self.checked_expr_list(partition, reference)?;
            let end = order.start as usize + order.len as usize;
            if end > self.expressions.sort_key_count() {
                return fail("names a window order run that is not in the pool");
            }
            for key in self.sort_key_list(order) {
                self.checked_expr(key.expr, reference)?;
            }
            for bound in [frame.start, frame.end] {
                match bound {
                    WindowBound::Preceding(offset) | WindowBound::Following(offset) => {
                        self.checked_expr(offset, reference)?;
                    }
                    WindowBound::UnboundedPreceding
                    | WindowBound::CurrentRow
                    | WindowBound::UnboundedFollowing => {}
                }
            }
            if matches!(frame.start, WindowBound::UnboundedFollowing)
                || matches!(frame.end, WindowBound::UnboundedPreceding)
            {
                return fail("has an impossible frame boundary");
            }
            let expressions = self.checked_expr_list(expressions, reference)?;
            if expressions.is_empty() {
                return fail("has no window expressions");
            }
            for &expression in expressions {
                if !matches!(self.expr(expression), Expr::Window { .. }) {
                    return fail(
                        "has something in its expression list that is not a window function",
                    );
                }
            }
        }
        Ok(())
    }
    pub(crate) fn validate_sort(&self, node: &logical::Sort, reference: NodeRef) -> Result<()> {
        let logical::Sort { keys, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            let end = keys.start as usize + keys.len as usize;
            if end > self.expressions.sort_key_count() {
                return fail("names a sort key run that is not in the pool");
            }
            if keys.is_empty() {
                return fail("sorts on nothing");
            }
            for key in self.sort_key_list(keys) {
                self.checked_expr(key.expr, reference)?;
            }
        }
        Ok(())
    }
    pub(crate) fn validate_limit(&self, node: &logical::Limit, reference: NodeRef) -> Result<()> {
        let logical::Limit { count, offset, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            for bound in [count, offset] {
                if let Some(expr) = bound.read() {
                    self.checked_expr(expr, reference)?;
                }
            }
            // Not a bound the query could have written, and a limit that skipped every row
            // would be a silent wrong answer rather than a failure further down.
            if offset == Bound::All {
                return fail("skips ALL rows, which is not an offset");
            }
        }
        Ok(())
    }
    pub(crate) fn validate_limit_percent(
        &self,
        node: &logical::LimitPercent,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::LimitPercent { percent, offset, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            for expr in percent.read().into_iter().chain(offset.read()) {
                self.checked_expr(expr, reference)?;
            }
            // Same rule as the plain limit above. A share that skipped every row would answer
            // nothing and say nothing about why.
            if offset == Bound::All {
                return fail("skips ALL rows, which is not an offset");
            }
        }
        Ok(())
    }
    pub(crate) fn validate_limit_ties(
        &self,
        node: &logical::LimitTies,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::LimitTies { keys, count, offset, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            let end = keys.start as usize + keys.len as usize;
            if end > self.expressions.sort_key_count() {
                return fail("names a sort key run that is not in the pool");
            }
            for key in self.sort_key_list(keys) {
                self.checked_expr(key.expr, reference)?;
            }
            for expr in [count.read(), offset.read()].into_iter().flatten() {
                self.checked_expr(expr, reference)?;
            }
            // Ties are the rows after the last one counted, so there has to be a count, and
            // the offset is the same rule as for a plain limit.
            if count == Bound::All || offset == Bound::All {
                return fail("has no count or skips ALL rows, which is not a limit with ties");
            }
        }
        Ok(())
    }
    pub(crate) fn validate_top_n(&self, node: &logical::TopN, reference: NodeRef) -> Result<()> {
        let logical::TopN { keys, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            let end = keys.start as usize + keys.len as usize;
            if end > self.expressions.sort_key_count() {
                return fail("names a sort key run that is not in the pool");
            }
            if keys.is_empty() {
                return fail("sorts on nothing");
            }
            for key in self.sort_key_list(keys) {
                self.checked_expr(key.expr, reference)?;
            }
        }
        Ok(())
    }
    pub(crate) fn validate_fetch(&self, node: &logical::Fetch, reference: NodeRef) -> Result<()> {
        let logical::Fetch { args, columns, row, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            self.checked_field_list(columns, reference)?;
            if self.checked_expr_list(args, reference)?.len() != 1 {
                return fail("reads other than exactly one file, which no ordinal identifies");
            }
            self.checked_expr(row, reference)?;
            if *self.expr_type(row) != LogicalType::BigInt {
                return fail("takes its ordinals from an expression that is not BIGINT");
            }
        }
        Ok(())
    }
    pub(crate) fn validate_table_fetch(
        &self,
        node: &logical::TableFetch,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::TableFetch { catalog, schema, table, columns, row, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            for name in [catalog, schema, table] {
                if name as usize >= self.expressions.string_count() {
                    return fail("names a string that is not in the table");
                }
            }
            self.checked_field_list(columns, reference)?;
            self.checked_expr(row, reference)?;
            if *self.expr_type(row) != LogicalType::BigInt {
                return fail("takes its ordinals from an expression that is not BIGINT");
            }
        }
        Ok(())
    }
    pub(crate) fn validate_distinct(
        &self,
        node: &logical::Distinct,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::Distinct { on, .. } = *node;

        {
            self.checked_expr_list(on, reference)?;
        }
        Ok(())
    }
    pub(crate) fn validate_join(&self, node: &logical::Join, reference: NodeRef) -> Result<()> {
        let logical::Join { conditions, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            for &condition in self.checked_expr_list(conditions, reference)? {
                if *self.expr_type(condition) != LogicalType::Boolean {
                    return fail("joins on a condition that is not BOOLEAN");
                }
            }
        }
        Ok(())
    }
    pub(crate) fn validate_link_join(
        &self,
        node: &logical::LinkJoin,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::LinkJoin { kind, conditions, rid, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            // Section 5.2's four. Right and full need the parent rows nothing pointed at,
            // which is the backward direction, and the rest are not joins over a key at all.
            if !matches!(kind, JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti) {
                return fail("reads a link for a join kind a forward link cannot answer");
            }
            let conditions = self.checked_expr_list(conditions, reference)?;
            // One, or two for a key over two columns, because the shape this node names is the
            // equalities of a declared relationship. Anything more is a filter the rewrite
            // should have left above the join, and accepting one here would mean silently
            // dropping it.
            if !(1..=2).contains(&conditions.len()) {
                return fail("reads a link for something other than a relationship's key");
            }
            for &condition in conditions {
                if *self.expr_type(condition) != LogicalType::Boolean {
                    return fail("joins on a condition that is not BOOLEAN");
                }
            }
            self.checked_expr(rid, reference)?;
            if *self.expr_type(rid) != LogicalType::BigInt {
                return fail("reads a link through a row id that is not BIGINT");
            }
        }
        Ok(())
    }
    pub(crate) fn validate_dependent_join(
        &self,
        node: &logical::DependentJoin,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::DependentJoin { kind, conditions, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            if matches!(kind, JoinKind::Right | JoinKind::Full | JoinKind::Positional) {
                return fail("has a join kind that cannot preserve an outer row dependency");
            }
            for &condition in self.checked_expr_list(conditions, reference)? {
                if *self.expr_type(condition) != LogicalType::Boolean {
                    return fail("joins on a condition that is not BOOLEAN");
                }
            }
        }
        Ok(())
    }
    pub(crate) fn validate_cross_product(
        &self,
        _node: &logical::CrossProduct,
        _reference: NodeRef,
    ) -> Result<()> {
        {}
        Ok(())
    }
    pub(crate) fn validate_materialized_cte(
        &self,
        node: &logical::MaterializedCte,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::MaterializedCte { name, columns, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            if name as usize >= self.expressions.string_count() {
                return fail("names a string that is not in the table");
            }
            self.checked_field_list(columns, reference)?;
        }
        Ok(())
    }
    pub(crate) fn validate_cte_scan(
        &self,
        node: &logical::CteScan,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::CteScan { name, columns, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            if name as usize >= self.expressions.string_count() {
                return fail("names a string that is not in the table");
            }
            self.checked_field_list(columns, reference)?;
        }
        Ok(())
    }
    pub(crate) fn validate_recursive_cte(
        &self,
        node: &logical::RecursiveCte,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::RecursiveCte { name, columns, key, aggregates, folds, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            if name as usize >= self.expressions.string_count() {
                return fail("names a string that is not in the table");
            }
            let width = self.checked_field_list(columns, reference)?.len();
            let calls = self.checked_field_list(aggregates, reference)?.len();
            for run in [key, folds] {
                if run.start as usize + run.len as usize > self.positions.len() {
                    return fail("names a position run that is not in the pool");
                }
            }
            if self.position_list(key).iter().any(|&at| at as usize >= width) {
                return fail("keys on a column it does not have");
            }
            let folds = self.position_list(folds);
            if folds.len() != 2 * calls {
                return fail("has a different number of aggregates than folds");
            }
            if folds.chunks(2).any(|fold| fold[0] as usize >= width) {
                return fail("folds into a column it does not have");
            }
        }
        Ok(())
    }
    pub(crate) fn validate_consistent(
        &self,
        node: &logical::Consistent,
        reference: NodeRef,
    ) -> Result<()> {
        let logical::Consistent { columns, reducer, .. } = *node;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        {
            if reducer as usize >= self.reducers.len() {
                return fail("names a join tree that is not in the pool");
            }
            let width = self.checked_field_list(columns, reference)?.len();
            let tree = &self.reducers[reducer as usize];
            if tree.extremes.len() != width {
                return fail("produces a different number of columns than it has extremes");
            }
            if tree.leaves.iter().any(|leaf| leaf.input >= reference) {
                return fail("reads a relation that is not behind it");
            }
            if tree
                .extremes
                .iter()
                .filter_map(|extreme| extreme.fetch)
                .any(|name| name as usize >= self.expressions.string_count())
            {
                return fail("fetches a column whose name is not in the table");
            }
            tree.validate()?;
        }
        Ok(())
    }
    pub(crate) fn validate_set_op(
        &self,
        _node: &logical::SetOp,
        _reference: NodeRef,
    ) -> Result<()> {
        {}
        Ok(())
    }
}

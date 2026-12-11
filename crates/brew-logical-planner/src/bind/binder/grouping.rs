//! Structured grouping-item expansion. Expression equivalence is resolved by the binder later.

use super::*;
use brew_parser::ast::{GroupingItem, GroupingRef};

const MAX_SETS: usize = 65_535;

pub(super) struct Items {
    pub(super) expressions: Vec<(ast::ExprRef, ast::ExprRef)>,
    pub(super) sets: Option<Vec<Vec<u32>>>,
}

fn capacity(count: Option<usize>) -> Result<usize> {
    count
        .filter(|&count| count <= MAX_SETS)
        .ok_or_else(|| Error::parser(format!("Maximum grouping set count of {MAX_SETS} exceeded")))
}

fn product(left: &[Vec<u32>], right: &[Vec<u32>]) -> Result<Vec<Vec<u32>>> {
    let count = capacity(left.len().checked_mul(right.len()))?;
    let mut sets = Vec::with_capacity(count);
    for one in left {
        for other in right {
            sets.push(one.iter().chain(other).copied().collect());
        }
    }
    Ok(sets)
}

fn item(
    ast: &Ast,
    at: GroupingRef,
    leaves: &mut Vec<ast::ExprRef>,
    depth: usize,
) -> Result<Vec<Vec<u32>>> {
    if depth > 64 {
        return Err(Error::binder("GROUP BY grouping-item nesting exceeds 64 levels"));
    }
    let (children, kind) = match ast.grouping(at) {
        GroupingItem::Expression(expression) => {
            let key = u32::try_from(leaves.len())
                .map_err(|_| Error::binder("too many grouping expressions"))?;
            leaves.push(expression);
            return Ok(vec![vec![key]]);
        }
        GroupingItem::Empty => return Ok(vec![Vec::new()]),
        GroupingItem::Tuple(children) => (children, 0),
        GroupingItem::Rollup(children) => (children, 1),
        GroupingItem::Cube(children) => (children, 2),
        GroupingItem::Sets(children) => {
            let mut sets = Vec::new();
            for &child in ast.grouping_list(children) {
                let more = item(ast, child, leaves, depth + 1)?;
                capacity(sets.len().checked_add(more.len()))?;
                sets.extend(more);
            }
            return Ok(sets);
        }
    };
    let children = ast
        .grouping_list(children)
        .iter()
        .map(|&child| item(ast, child, leaves, depth + 1))
        .collect::<Result<Vec<_>>>()?;
    match kind {
        0 => children.iter().try_fold(vec![Vec::new()], |held, child| product(&held, child)),
        1 => {
            capacity(children.len().checked_add(1))?;
            let mut prefixes = vec![vec![Vec::new()]];
            let mut count = 1usize;
            for child in &children {
                let next = product(prefixes.last().expect("empty prefix exists"), child)?;
                count = capacity(count.checked_add(next.len()))?;
                prefixes.push(next);
            }
            let mut sets = Vec::with_capacity(count);
            for prefix in prefixes.into_iter().rev() {
                sets.extend(prefix);
            }
            Ok(sets)
        }
        _ => {
            let mut sets = vec![Vec::new()];
            for child in &children {
                capacity(sets.len().checked_mul(1 + child.len()))?;
                let included = product(&sets, child)?;
                sets.extend(included);
            }
            Ok(sets)
        }
    }
}

pub(super) fn expand(ast: &Ast, clause: ast::Slice) -> Result<(Vec<ast::ExprRef>, Vec<Vec<u32>>)> {
    let mut leaves = Vec::new();
    let mut sets = vec![Vec::new()];
    for &group in ast.grouping_list(clause) {
        sets = product(&sets, &item(ast, group, &mut leaves, 0)?)?;
    }
    Ok((leaves, sets))
}

impl Binder<'_> {
    pub(crate) fn bind_grouping(
        &mut self,
        ast: &Ast,
        args: &[ast::ExprRef],
        scope: &Scope,
    ) -> Result<ExprRef> {
        if self.in_aggregate || self.in_filter {
            return Err(Error::binder(
                "GROUPING is not supported inside aggregate arguments or aggregate filters",
            ));
        }
        if self.clause == "WHERE clause" {
            return Err(Error::binder(format!("GROUPING is not supported in the {}", self.clause)));
        }
        let Some(aggregation) = self.aggregation.as_ref().filter(|a| !a.groups.is_empty()) else {
            return Err(Error::binder("GROUPING statement cannot be used without groups"));
        };
        let count = if args.is_empty() { aggregation.groups.len() } else { args.len() };
        if count > 63 {
            return Err(Error::binder(
                "GROUPING statement cannot have more than 63 grouping columns",
            ));
        }
        let index = aggregation.index;
        let groups = aggregation.groups.clone();
        let advanced = aggregation.sets.is_some();
        if args.is_empty() {
            return Ok(if advanced {
                self.column(index, groups.len(), LogicalType::BigInt)
            } else {
                self.add_constant(Value::BigInt(0))
            });
        }
        let mut positions = Vec::with_capacity(count);
        for &arg in args {
            let before = std::mem::replace(&mut self.in_aggregate, true);
            let bound = self.bind_expr(ast, arg, scope);
            self.in_aggregate = before;
            let bound = bound?;
            let position =
                groups.iter().position(|&key| self.same_expr(key, bound)).ok_or_else(|| {
                    Error::binder("GROUPING argument must be a grouping column of this query block")
                })?;
            positions.push(position);
        }
        if !advanced {
            return Ok(self.add_constant(Value::BigInt(0)));
        }
        let mask = self.column(index, groups.len(), LogicalType::BigInt);
        let mut result = self.add_constant(Value::BigInt(0));
        for position in positions {
            let shift = self.add_constant(Value::BigInt((groups.len() - position - 1) as i64));
            let bit = self.call(">>", vec![mask, shift])?;
            let one = self.add_constant(Value::BigInt(1));
            let bit = self.call("&", vec![bit, one])?;
            let one = self.add_constant(Value::BigInt(1));
            let shifted = self.call("<<", vec![result, one])?;
            result = self.call("|", vec![shifted, bit])?;
        }
        Ok(result)
    }
}

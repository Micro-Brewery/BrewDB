//! Heterogeneous relations stored in contiguous pools of concrete values.

use crate::plan::{LogicalOperator, NodeRef, Plan};
use brew_common::Span;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt::Debug;
use std::ops::{Index, IndexMut};

/// Input accepted by the plan builder; owned snapshots are unpacked into concrete pools.
#[doc(hidden)]
pub trait InsertOperator {
    /// Insert the concrete value while retaining its source range.
    fn insert(self, plan: &mut Plan, span: Span) -> NodeRef;
}
impl<T: LogicalOperator + Clone> InsertOperator for T {
    fn insert(self, plan: &mut Plan, span: Span) -> NodeRef {
        plan.insert_operator(self, span)
    }
}
impl InsertOperator for Box<dyn LogicalOperator> {
    fn insert(self, plan: &mut Plan, span: Span) -> NodeRef {
        self.insert_owned(plan, span)
    }
}

trait Pool: Debug + Send + Sync {
    fn clone_pool(&self) -> Box<dyn Pool>;
    fn as_any_mut(&mut self) -> &mut dyn Any;
    fn get(&self, at: usize) -> &dyn LogicalOperator;
    fn get_mut(&mut self, at: usize) -> &mut dyn LogicalOperator;
    fn remove(&mut self, at: usize);
}
#[derive(Debug, Clone)]
struct TypedPool<T> {
    values: Vec<Option<T>>,
    free: Vec<usize>,
}
impl<T: LogicalOperator + Clone> Pool for TypedPool<T> {
    fn clone_pool(&self) -> Box<dyn Pool> {
        Box::new(self.clone())
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
    fn get(&self, at: usize) -> &dyn LogicalOperator {
        self.values[at].as_ref().expect("live operator slot")
    }
    fn get_mut(&mut self, at: usize) -> &mut dyn LogicalOperator {
        self.values[at].as_mut().expect("live operator slot")
    }
    fn remove(&mut self, at: usize) {
        self.values[at] = None;
        self.free.push(at);
    }
}
#[derive(Debug, Clone, Copy)]
struct Position {
    pool: u32,
    at: u32,
}

/// Node identities index this table; concrete values retain their own contiguous layout.
#[derive(Debug, Default)]
pub(crate) struct OperatorArena {
    nodes: Vec<Position>,
    pools: Vec<Box<dyn Pool>>,
    types: HashMap<TypeId, usize>,
}
impl Clone for OperatorArena {
    fn clone(&self) -> Self {
        Self {
            nodes: self.nodes.clone(),
            pools: self.pools.iter().map(|p| p.clone_pool()).collect(),
            types: self.types.clone(),
        }
    }
}
impl OperatorArena {
    pub(crate) fn len(&self) -> usize {
        self.nodes.len()
    }

    pub(crate) fn push<T: LogicalOperator + Clone>(&mut self, value: T) -> NodeRef {
        let pool = *self.types.entry(TypeId::of::<T>()).or_insert_with(|| {
            let id = self.pools.len();
            self.pools.push(Box::new(TypedPool::<T> { values: Vec::new(), free: Vec::new() }));
            id
        });
        let values = self.pools[pool]
            .as_any_mut()
            .downcast_mut::<TypedPool<T>>()
            .expect("type-indexed operator pool");
        let at = if let Some(at) = values.free.pop() {
            values.values[at] = Some(value);
            at
        } else {
            let at = values.values.len();
            values.values.push(Some(value));
            at
        };
        let id = self.nodes.len();
        self.nodes.push(Position {
            pool: pool.try_into().expect("operator pool count fits u32"),
            at: at.try_into().expect("operator pool length fits u32"),
        });
        id.try_into().expect("operator arena length fits u32")
    }

    pub(crate) fn replace_position(&mut self, at: usize, appended: usize) {
        assert_eq!(appended + 1, self.nodes.len());
        let old = self.nodes[at];
        self.nodes[at] = self.nodes.pop().expect("appended operator has an identity");
        self.pools[old.pool as usize].remove(old.at as usize);
    }
}
impl Index<usize> for OperatorArena {
    type Output = dyn LogicalOperator;
    fn index(&self, at: usize) -> &Self::Output {
        let p = self.nodes[at];
        self.pools[p.pool as usize].get(p.at as usize)
    }
}
impl IndexMut<usize> for OperatorArena {
    fn index_mut(&mut self, at: usize) -> &mut Self::Output {
        let p = self.nodes[at];
        self.pools[p.pool as usize].get_mut(p.at as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::{OperatorArena, TypedPool};
    use crate::plan::{Dummy, Filter};

    #[test]
    fn replacing_types_reuses_slots_instead_of_retaining_dead_operators() {
        let mut arena = OperatorArena::default();
        let id = arena.push(Dummy);
        for _ in 0..1000 {
            let appended = arena.push(Filter { input: 0, predicate: 0 });
            arena.replace_position(id as usize, appended as usize);
            let appended = arena.push(Dummy);
            arena.replace_position(id as usize, appended as usize);
        }
        assert_eq!(arena.len(), 1);
        assert_eq!(arena.pools.len(), 2);
        for pool in &mut arena.pools {
            let stored = if let Some(pool) = pool.as_any_mut().downcast_mut::<TypedPool<Dummy>>() {
                pool.values.len()
            } else {
                pool.as_any_mut().downcast_mut::<TypedPool<Filter>>().unwrap().values.len()
            };
            assert_eq!(stored, 1, "replacement left dead values in a typed pool");
        }
    }
}

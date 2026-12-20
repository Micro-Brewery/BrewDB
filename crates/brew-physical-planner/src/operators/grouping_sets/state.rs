//! One scan and one scalar evaluation per batch, with independent ordinary aggregate states.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use brew_common::{Cancel, Error, LogicalType, Result, Session, Value};
use brew_expr::{BoundSchema, ExpressionExecutor, ExpressionState};
use brew_logical_planner::Plan;
use brew_pipeline::Lease;
use brew_pipeline::{GlobalSourceState, Morsel, Progress, Sink};
use brew_vector::{Chunk, Vector};

use crate::operators::Buffered;
use crate::operators::aggregate::sink::{AggregateSink, Partitioned};

/// The per-query states share the query's memory account, never a budget per set.
#[derive(Debug)]
pub(crate) struct GroupingSetsSink<'a> {
    aggregates: Vec<AggregateSink<'a>>,
    inputs: ExpressionExecutor,
    input_maps: Vec<Vec<usize>>,
    cancel: Cancel,
    output: Arc<GroupingSetsSource>,
}

#[derive(Debug)]
pub(crate) struct Local {
    aggregates: Vec<Partitioned>,
    scratch: ExpressionState,
    evaluated: Vec<Vector>,
}

/// The source keeps the child buffers and their reservations until consumed. Prefixes number
/// chunks contiguously across sets without copying or gathering their result rows.
#[derive(Debug)]
pub(crate) struct GroupingSetsSource {
    buffers: Vec<Buffered>,
    layouts: Vec<Vec<Option<usize>>>,
    masks: Vec<i64>,
    types: Vec<LogicalType>,
    prefixes: Mutex<Vec<u64>>,
    handed: AtomicU64,
}

impl<'a> GroupingSetsSink<'a> {
    pub(crate) fn new(
        plan: &'a Plan,
        input: &BoundSchema,
        operator: &crate::GroupingSets,
        resources: &crate::ExecutionResources<'_, 'a>,
        session: &Session,
    ) -> Result<(Self, Arc<GroupingSetsSource>)> {
        let key_count = operator.groups.len as usize;
        let (groups, calls) = operator.exprs.split_at(key_count);
        let mut aggregates = Vec::with_capacity(operator.sets.len());
        let mut buffers = Vec::with_capacity(operator.sets.len());
        let mut layouts = Vec::with_capacity(operator.sets.len());
        let mut masks = Vec::with_capacity(operator.sets.len());
        let mut roots = Vec::new();
        let mut input_maps = Vec::with_capacity(operator.sets.len());
        for set in operator.sets.iter() {
            let keys: Vec<_> = set.iter().map(|&key| groups[key as usize]).collect();
            let (aggregate, buffer) = AggregateSink::new_expressions(
                plan,
                input,
                operator.index,
                (&keys, calls),
                resources.memory,
                resources.counters.cloned(),
                resources.cancel.clone(),
            )?;
            let aggregate = aggregate.in_session(session);
            let aggregate = if session.rules().enabled(brew_common::Rule::MemoryReservation) {
                aggregate.reserved()
            } else {
                aggregate
            };
            let mut positions = Vec::new();
            for root in aggregate.input_roots() {
                let at = match roots.iter().position(|&held| held == root) {
                    Some(at) => at,
                    None => {
                        roots.push(root);
                        roots.len() - 1
                    }
                };
                positions.push(at);
            }
            input_maps.push(positions);
            let layout = (0..key_count)
                .map(|key| set.iter().position(|&active| active as usize == key))
                .collect();
            let mask = (0..key_count).fold(0i64, |mask, key| {
                mask | if set.contains(&(key as u32)) { 0 } else { 1i64 << (key_count - key - 1) }
            });
            layouts.push(layout);
            masks.push(mask);
            aggregates.push(aggregate);
            buffers.push(buffer);
        }
        let output = Arc::new(GroupingSetsSource {
            buffers,
            layouts,
            masks,
            types: groups.iter().map(|&group| plan.expr_type(group).clone()).collect(),
            prefixes: Mutex::default(),
            handed: AtomicU64::default(),
        });
        let inputs = ExpressionExecutor::shared(plan, &roots, input)?.in_session(session);
        Ok((
            Self {
                aggregates,
                inputs,
                input_maps,
                cancel: resources.cancel.clone(),
                output: Arc::clone(&output),
            },
            output,
        ))
    }
}

impl Sink for GroupingSetsSink<'_> {
    type Local = Local;

    fn local(&self) -> Local {
        Local {
            aggregates: self.aggregates.iter().map(Sink::local).collect(),
            scratch: self.inputs.scratch(),
            evaluated: Vec::new(),
        }
    }

    fn weight(&self) -> usize {
        self.aggregates.iter().map(Sink::weight).sum::<usize>() + self.inputs.passes()
    }

    fn finalize_degree(&self, ceiling: usize) -> usize {
        self.aggregates
            .iter()
            .map(|aggregate| aggregate.finalize_degree(ceiling))
            .max()
            .unwrap_or(1)
    }

    fn sink(&self, chunk: &Chunk, local: &mut Local) -> Result<Progress> {
        self.cancel.check()?;
        // Settle once before evaluation: discarded rows must not raise or advance sequences.
        let settled;
        let chunk = if chunk.kept().is_some() {
            settled = chunk.clone().settled()?;
            &settled
        } else {
            chunk
        };
        if chunk.is_empty() {
            return Ok(Progress::More);
        }
        local.evaluated.clear();
        self.inputs.evaluate(chunk, &mut local.scratch, &mut local.evaluated)?;
        for ((aggregate, positions), state) in
            self.aggregates.iter().zip(&self.input_maps).zip(&mut local.aggregates)
        {
            self.cancel.check()?;
            let values = positions.iter().map(|&at| local.evaluated[at].clone()).collect();
            if aggregate.sink_evaluated(values, chunk.len(), state)? != Progress::More {
                return Err(Error::internal(
                    "an unbounded grouping-set aggregate stopped its input",
                ));
            }
        }
        Ok(Progress::More)
    }

    fn combine(&self, local: Local) -> Result<()> {
        for (aggregate, state) in self.aggregates.iter().zip(local.aggregates) {
            self.cancel.check()?;
            aggregate.combine(state)?;
        }
        Ok(())
    }

    fn finalize(&self, threads: &Lease<'_>) -> Result<()> {
        let mut prefixes = vec![0u64];
        for (aggregate, buffer) in self.aggregates.iter().zip(&self.output.buffers) {
            self.cancel.check()?;
            // Finish sets sequentially on the existing lease; each kernel may use that lease.
            aggregate.finalize(threads)?;
            prefixes.push(prefixes.last().copied().unwrap_or(0) + buffer.len()? as u64);
        }
        *self.output.prefixes.lock().map_err(poisoned)? = prefixes;
        Ok(())
    }
}

impl GlobalSourceState for GroupingSetsSource {
    fn morsel(&self) -> Option<Morsel> {
        let prefixes = self.prefixes.lock().ok()?;
        let index = self.handed.fetch_add(1, Ordering::Relaxed);
        if index >= *prefixes.last()? {
            return None;
        }
        let set = prefixes.partition_point(|&start| start <= index) - 1;
        let position = index - prefixes[set];
        Some(Morsel::new(index, position, position + 1))
    }

    fn morsels(&self, threads: usize, weight: usize) -> Option<usize> {
        Some(
            self.buffers
                .iter()
                .filter_map(|buffer| buffer.morsels(threads, weight))
                .sum::<usize>()
                .min(threads),
        )
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        let set = {
            let prefixes = self.prefixes.lock().map_err(poisoned)?;
            if morsel.index() >= prefixes.last().copied().unwrap_or(0) {
                return Err(Error::internal("a grouping-set source received an unknown morsel"));
            }
            prefixes.partition_point(|&start| start <= morsel.index()) - 1
        };
        let progress = self.buffers[set].read(morsel, out)?;
        let active = self.layouts[set].iter().flatten().count();
        let mut columns: Vec<_> = self.layouts[set]
            .iter()
            .zip(&self.types)
            .map(|(position, ty)| match position {
                Some(position) => out.columns()[*position].clone(),
                None => Vector::constant(ty.clone(), Value::Null, out.len()),
            })
            .collect();
        columns.push(Vector::constant(
            LogicalType::BigInt,
            Value::BigInt(self.masks[set]),
            out.len(),
        ));
        columns.extend_from_slice(&out.columns()[active..]);
        *out = Chunk::new(columns)?;
        Ok(progress)
    }
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a grouping-set output lock was poisoned")
}

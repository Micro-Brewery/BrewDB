//! Concrete aggregate definitions and contract states. Native executors use the inline ABI.
use crate::aggregate::Accumulator;
use crate::registry::{AggregateFunctionBinding, AggregateFunctionFactory};
use brew_common::{Error, Result};
use brew_expr::function::{AggregateFunction, AggregateState, FunctionDescriptor, Signature};
use brew_vector::Vector;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct Definition {
    pub name: &'static str,
}
#[derive(Debug)]
struct Function {
    name: String,
    signature: Signature,
    template: Accumulator,
}
#[derive(Debug)]
struct State {
    name: String,
    signature: Signature,
    accumulator: Accumulator,
}
impl AggregateFunctionFactory for Definition {
    fn bind(
        &self,
        signature: &Signature,
        options: &crate::registry::AggregateOptions,
    ) -> Result<Option<AggregateFunctionBinding>> {
        let execution_name = crate::aggregate::registration::native_name(self.name, options);
        let template = Accumulator::new(&execution_name, &signature.returns)?;
        let mut descriptor =
            match crate::aggregate::signature::definitions().iter().find(|d| d.name == self.name) {
                Some(definition) => definition.descriptor(
                    brew_expr::function::FunctionKind::Aggregate,
                    signature,
                    crate::aggregate::signature::ALIASES,
                ),
                None => FunctionDescriptor::aggregate(
                    self.name,
                    signature.arguments.clone(),
                    signature.returns.clone(),
                ),
            };
        descriptor.name = execution_name.clone();
        Ok(Some(AggregateFunctionBinding {
            descriptor,
            implementation: Arc::new(Function {
                name: execution_name.to_owned(),
                signature: signature.clone(),
                template,
            }),
        }))
    }
}
impl AggregateFunction for Function {
    fn create_state(&self) -> Box<dyn AggregateState> {
        Box::new(State {
            name: self.name.clone(),
            signature: self.signature.clone(),
            accumulator: self.template.clone(),
        })
    }
    fn state_type(&self) -> &'static str {
        "brew.aggregate.inline.v1"
    }
    fn mergeable(&self) -> bool {
        true
    }
    fn builtin_lowering(&self) -> Option<&str> {
        Some(&self.name)
    }
}
impl AggregateState for State {
    fn update(&mut self, arguments: &[&Vector], rows: usize) -> Result<()> {
        if arguments.len() != self.signature.arguments.len()
            || arguments
                .iter()
                .zip(&self.signature.arguments)
                .any(|(a, t)| a.len() != rows || a.logical_type() != t)
        {
            return Err(Error::internal("aggregate argument shape does not match its signature"));
        }
        // The public reference contract accepts borrowed vectors. Native grouped backends retain
        // their original owned-slice ABI and call the run/scatter loops directly.
        let arguments = arguments.iter().map(|a| (*a).clone()).collect::<Vec<_>>();
        self.accumulator.update_run(&arguments, rows)
    }
    fn merge(&mut self, other: &dyn AggregateState) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .filter(|other| other.name == self.name && other.signature == self.signature)
            .ok_or_else(|| Error::internal("incompatible aggregate states to merge"))?;
        self.accumulator.combine(&other.accumulator)
    }
    fn finalize(&self) -> Result<brew_common::Value> {
        self.accumulator.finish()
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

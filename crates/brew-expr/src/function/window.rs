//! Dedicated window contracts over caller-selected partition positions and frames.
use super::{FunctionDescriptor, Signature};
use brew_common::{FunctionRules, Result, Value};
use brew_vector::Vector;
use std::{fmt::Debug, ops::Range, sync::Arc};

pub trait WindowFunctionFactory: Debug + Send + Sync {
    fn bind(&self, signature: &Signature) -> Result<Option<WindowFunctionBinding>>;
}
#[derive(Debug)]
pub struct WindowFunctionBinding {
    pub descriptor: FunctionDescriptor,
    pub implementation: Arc<dyn WindowFunction>,
}
/// Ranking positions computed by the operator's ordering. Counts are one-based; peer_end is
/// exclusive and length is the number of rows in the ranking domain (partition or ordered frame).
#[derive(Debug, Clone, Copy)]
pub struct WindowPosition {
    pub row_number: usize,
    pub rank: usize,
    pub dense_rank: usize,
    pub peer_end: usize,
    pub length: usize,
}
/// A caller-selected frame, already ordered and with exclusions applied. The usual range needs
/// no allocation. Selected row numbers retain identity in the borrowed argument columns.
#[derive(Debug, Clone)]
pub enum WindowFrame<'a> {
    Range(Range<usize>),
    Selected(&'a [usize]),
}
impl WindowFrame<'_> {
    pub fn rows(&self) -> impl DoubleEndedIterator<Item = usize> + '_ {
        let len = match self {
            Self::Range(range) => range.len(),
            Self::Selected(rows) => rows.len(),
        };
        (0..len).map(move |at| match self {
            Self::Range(range) => range.start + at,
            Self::Selected(rows) => rows[at],
        })
    }
}
/// The backend supplies row/frame/peer selection. No planner, sort keys or scheduler enters expr.
#[derive(Debug)]
pub struct WindowContext<'a> {
    pub row: usize,
    pub position: WindowPosition,
    pub frame: WindowFrame<'a>,
    pub ignore_nulls: bool,
    pub rules: FunctionRules,
}
/// A selected frame uses the operator's existing peer/rank/null policy context.
#[derive(Debug)]
pub struct WindowFunctionArgs<'a> {
    pub arguments: &'a [&'a Vector],
    pub rows: usize,
    pub return_field: super::ReturnField<'a>,
    pub context: &'a WindowContext<'a>,
}
/// A whole partition, such as fill; it does not require a fabricated per-row frame.
#[derive(Debug)]
pub struct WindowPartitionArgs<'a> {
    pub arguments: &'a [&'a Vector],
    pub rows: usize,
    pub return_field: super::ReturnField<'a>,
    pub order: &'a Vector,
}
/// Dedicated window implementation. Native builtins may lower once to their typed computation.
pub trait WindowFunction: Debug + Send + Sync {
    fn evaluate_frame(&self, arguments: WindowFunctionArgs<'_>) -> Result<Value>;
    fn evaluate_partition(&self, _arguments: WindowPartitionArgs<'_>) -> Result<Option<Vector>> {
        Ok(None)
    }
    fn builtin_lowering(&self) -> Option<&str> {
        None
    }
}

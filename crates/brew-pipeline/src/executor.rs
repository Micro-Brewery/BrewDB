use std::sync::Arc;

use brew_common::BrewResult;
use brew_vector::Chunk;

use crate::schedule::{Branch, Step};
use crate::{LocalState, OperatorResult, SinkResult, SourceResult, TaskContext};

/// Task-private counterparts of the shared states in [`Branch`].
/// Both operator vectors use the same index as the pipeline definition.
struct Locals {
    source: LocalState,
    operators: Vec<LocalState>,
    sink: LocalState,
}

pub(crate) struct PipelineExecutor {
    branch: Arc<Branch>,
    locals: Option<Locals>,
    // Slot i is the input to operator i. The final slot feeds the sink.
    // Retained inputs form a stack of operators with more output to drain.
    inputs: Vec<Option<Chunk>>,
    // An operator cut off upstream input. Its last output may still be in flight.
    finished: bool,
}

impl PipelineExecutor {
    pub(crate) fn new(branch: Arc<Branch>) -> Self {
        let inputs = vec![None; branch.operators.len() + 1];
        Self {
            branch,
            locals: None,
            inputs,
            finished: false,
        }
    }

    pub(crate) fn run(&mut self, ctx: &TaskContext) -> BrewResult<Step> {
        let b = &self.branch;
        let p = &b.pipeline;
        if self.locals.is_none() {
            self.locals = Some(Locals {
                source: p.source.init_local(ctx, b.source.as_ref())?,
                operators: p
                    .operators
                    .iter()
                    .zip(&b.operators)
                    .map(|(op, state)| op.init_local(ctx, state.as_ref()))
                    .collect::<BrewResult<_>>()?,
                sink: b.sink().init_local(ctx, b.sink.as_ref())?,
            });
        }
        let local = self.locals.as_mut().unwrap();
        // Count pulls and drains separately. The last pull can yield before
        // its input reaches the sink, and fan-out can yield without a new pull.
        // Background pressure can preempt either counter at any step.
        let budget = ctx.chunks_per_slice();
        let mut pulled = 0;
        let mut drained = 0;
        loop {
            ctx.check_cancelled()?;
            if pulled >= budget || drained >= budget || ctx.should_yield() {
                return Ok(Step::Yield);
            }
            // Drain downstream first. If A and B both have more output,
            // resume B before A so A cannot overwrite B's pending input.
            let Some(i) = self.inputs.iter().rposition(Option::is_some) else {
                if self.finished {
                    break;
                }
                match p
                    .source
                    .next_chunk(ctx, b.source.as_ref(), local.source.as_mut())?
                {
                    SourceResult::Blocked(wait) => return Ok(Step::Blocked(wait)),
                    SourceResult::Finished => break,
                    SourceResult::HaveMore(chunk) => {
                        pulled += 1;
                        if !chunk.is_empty() {
                            self.inputs[0] = Some(chunk);
                        }
                    }
                }
                continue;
            };
            let input = self.inputs[i].as_ref().unwrap();
            if i == p.operators.len() {
                match b
                    .sink()
                    .sink(ctx, b.sink.as_ref(), local.sink.as_mut(), input)?
                {
                    SinkResult::Blocked(wait) => return Ok(Step::Blocked(wait)),
                    SinkResult::Finished => break,
                    SinkResult::NeedMoreInput => {
                        self.inputs[i] = None;
                        drained += 1;
                    }
                }
                continue;
            }

            let mut output = Chunk::new_zero_cols(0, None)?;
            match p.operators[i].execute(
                ctx,
                b.operators[i].as_ref(),
                local.operators[i].as_mut(),
                input,
                &mut output,
            )? {
                OperatorResult::Blocked(wait) => return Ok(Step::Blocked(wait)),
                // Leave slot i intact. A nonempty output in i + 1 takes
                // priority until downstream has consumed it.
                OperatorResult::HaveMoreOutput => {}
                OperatorResult::NeedMoreInput => self.inputs[i] = None,
                OperatorResult::Finished => {
                    // Discard even upstream producers with more output.
                    // The final output still goes through the normal path below.
                    self.finished = true;
                    self.inputs[..=i].fill(None);
                }
            }
            if output.is_empty() {
                drained += 1;
            } else {
                self.inputs[i + 1] = Some(output);
            }
        }
        ctx.check_cancelled()?;
        let local = self.locals.take().unwrap();
        b.sink().combine(ctx, b.sink.as_ref(), local.sink)?;
        Ok(b.combined())
    }
}

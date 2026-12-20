//! An expression prepared once for a pipeline and then evaluated over every chunk.
//!
//! `docs/specs/engine/04-expressions.md`. [`evaluate`](crate::evaluate) walks the plan's expression tree
//! on every chunk, which means it does four things per chunk that depend on nothing about the
//! chunk: it recurses, it resolves every column reference by a linear search through the schema, it
//! clones a [`LogicalType`] for every node, and it copies the whole column a [`ColumnExpr`] names.
//! Over `hits` at a hundred thousand chunks that is a hundred thousand schema searches per column
//! reference and a hundred thousand copies of every column any expression mentions.
//!
//! This type does all four once. The tree is flattened into a post order array, so evaluating it is
//! a loop over that array and the recursion is gone with it. Column references are resolved to
//! positions when the pipeline is built. Types are held here rather than cloned out of the plan.
//! And a column reference is not a step that produces anything: it is read straight out of the chunk
//! at the point an operand is wanted, so the column is never copied at all.
//!
//! # What is shared and what is not
//!
//! [`ExpressionExecutor`] is immutable after it is built and is `Send` and `Sync`, so one of them serves every
//! thread running a copy of the pipeline. [`ExpressionState`] is the per chunk working space and there is
//! one per pipeline instance. That split is not for this layer's benefit. It is the same split every
//! operator needs at layer eight, where the scheduler runs one pipeline on as many threads as it has
//! morsels for, and building it here means the operators above are written against it from the start
//! rather than retrofitted onto it.
//!
//! # What is still allocated per chunk
//!
//! Two things, and both are named rather than hidden. A node with four or more operands gathers
//! references to them into a `Vec<&Vector>` so a kernel can take a slice, which is one allocation of
//! pointers rather than a copy of any data, and which a node of one, two or three operands does on
//! the stack instead. And every kernel allocates the vector it returns, because no kernel in
//! the expression evaluator takes an output parameter. The second is much the larger of the two and it is the
//! one tier 1 fusion removes, which is scheduled after layer six for the reason
//! `docs/specs/engine/04-expressions.md` gives: once the tree walk is gone what is left to save is pass
//! count, and at 1024 rows the intermediate vectors are eight kilobytes and stay in L1.

use super::calls::Call;
use crate::predicate::{
    Comparison, Connective, Found, Held, Lookup, Members, combine, compare_prepared, in_set,
    refine_flags, refine_prepared, select_prepared, selection,
};
use crate::{
    AggregateExpr, BoundExprVisitor, CaseExpr, CastExpr, ColumnExpr, CompareExpr, CompareOp,
    ConjunctionExpr, ConstantExpr, ExprRef, Expression, FunctionExpr, InputExpr, LambdaExpr,
    LambdaParamExpr, WindowExpr,
};
use brew_common::stage::{self, Stage};
use brew_common::{
    Cancel, Error, ErrorCode, LogicalType, PhysicalType, Result, Session, SessionTimeZone, Span,
    Value,
};
use brew_vector::{Assembly, Builder, Chunk, Form, Selection, Vector};
use std::collections::HashMap;
use std::sync::Arc;

use super::fused::Fused;
use super::lambda::{Lambda, lambda_call};
use super::ordering::Ordering;
use super::written::written;
use crate::BoundSchema;

/// The scheduler's half of the expression contract, imposed now rather than at layer eight.
///
/// A prepared expression is the immutable half of a pipeline and layer eight hands one of them to
/// every thread running that pipeline. That is only sound if it holds nothing thread local, and the
/// way to find out on the commit that breaks it rather than eight layers later is to ask the
/// compiler here, exactly as [`Chunk`] does for the data plane.
const _: () = {
    const fn assert_shareable<T: Send + Sync>() {}
    assert_shareable::<ExpressionExecutor>();
};

/// One or more bound expressions, flattened and resolved against a schema.
///
/// Built once per pipeline with [`ExpressionExecutor::new`] and evaluated per chunk with
/// [`ExpressionExecutor::evaluate`] or [`ExpressionExecutor::evaluate_one`], each of which wants the [`ExpressionState`] that
/// [`ExpressionExecutor::scratch`] hands out.
#[derive(Debug)]
pub struct ExpressionExecutor {
    /// The nodes in post order, so every node's operands have already been computed when it runs.
    steps: Vec<Step>,
    /// The type each step produces, indexed the same way as `steps`.
    ///
    /// A parallel array rather than a field in the variant, for the reason [`Expression`] gives: a
    /// [`LogicalType`] owns a `Vec` for its nested cases and putting one in every variant would make
    /// the common variants several times larger for the benefit of the rare ones.
    types: Vec<LogicalType>,
    /// The source range each step came from, indexed the same way as `steps`.
    spans: Vec<Span>,
    /// The operand lists of the steps that have one, as runs of step indices.
    operands: Vec<usize>,
    /// The last step that reads each step's slot, or `usize::MAX` for one nothing reads.
    ///
    /// A slot is emptied as soon as the step that was the last to read it has run. Keeping every
    /// intermediate alive to the end of the array instead is what the first measured version of this
    /// did, and a chain of eight additions was slower prepared than walked because of it: nine live
    /// intermediates at eight kilobytes each is seventy two kilobytes of working set where the tree
    /// walk has two, and two is the pair the allocator hands back and forth and that stays in L1.
    /// Everything else about the prepared form was faster and this one thing paid all of it back.
    last_use: Vec<usize>,
    /// The step index each expression this was built from ends at.
    roots: Vec<usize>,
    /// Whether each entry of [`roots`](Self::roots) is the last one naming its step.
    ///
    /// Two expressions of one projection can end at the same step, because a shared subexpression is
    /// compiled once, and then the first of them has to copy the answer and the last of them can
    /// take it. Which is which is a property of `roots` alone, so it is settled here rather than
    /// counted again on every chunk. Counting it per chunk is what [`evaluate`](Self::evaluate) used
    /// to do, through a `HashMap` it allocated and hashed every call, and on TPC-H Q1 that map was a
    /// measurable part of the query for an answer that never changed.
    last_root: Vec<bool>,
    /// Whether each step is string work, which is charged to [`Stage::Strings`] when it runs.
    ///
    /// Settled once here from the types, so the check on every chunk is an index rather than a
    /// look at the step and its operands.
    strings: Vec<bool>,
    /// The step already compiled for each shared plan expression.
    shared: HashMap<ExprRef, usize>,
    share: bool,
    /// Whether a tree of decimal arithmetic is run as one [`Fused`] step. Off only for the steps a
    /// fused one falls back to, which would otherwise fuse themselves again.
    fuse: bool,
    /// The parsed zone used only by casts whose answer depends on the session.
    time_zone: SessionTimeZone,
}

/// How few rows the masks of [`ExpressionExecutor::masked`] go on to read after, as one in this many.
///
/// A mask reads a block of 64 rows whole if any row of it is left, and a packed block compared in
/// lanes is about a hundred instructions, under two a row. The threaded walk reads only the rows
/// left, and on a packed column that is a gather, a compare and a list, which was near seventy
/// instructions a row on TPC-H q06's `l_quantity`. So the mask is the cheaper of the two down to
/// about one row in forty, and sixty four leaves it the blocks where most rows are gone.
const MASK_FLOOR: usize = 64;

/// What one pass of [`ExpressionExecutor::masked`] narrows the mask by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Masking {
    /// The column at this place in the chunk against the literals of the operands that compare it.
    Within(usize),
    /// The column at the first place standing in the comparison to the column at the second.
    Against(Comparison, usize, usize),
}

/// One node of a flattened expression.
///
/// A step refers to its operands by their index in [`ExpressionExecutor::steps`], which is always smaller than
/// its own because the array is in post order.
#[derive(Debug)]
enum Step {
    /// A column of the chunk, by resolved position.
    ///
    /// This step computes nothing. Its slot stays empty and an operand that names it is read out of
    /// the chunk, which is the whole of what makes a column reference free rather than a copy.
    Column(usize),
    /// A literal, materialized into a constant vector as long as the chunk.
    Constant(Value),
    /// A cast to this step's own type.
    Cast {
        cast: super::calls::Cast,
        /// The step being cast.
        input: usize,
        /// Whether a failed cast yields null instead of raising.
        try_cast: bool,
    },
    /// A binary comparison.
    Compare {
        /// Which comparison.
        op: Comparison,
        /// The left operand's step.
        left: usize,
        /// The right operand's step.
        right: usize,
        /// The side that is a literal, in the one row column the comparison loops read it through,
        /// and `None` when neither side is one.
        ///
        /// Built here because the loops read both sides through a slice, so the constant side has
        /// to become a column somewhere, and the plan says which side that is. For a string it is
        /// also where the four byte prefix comes from, which is what almost every row of a string
        /// comparison is decided by.
        held: Option<Held>,
    },
    /// An `AND` or `OR` over a run of [`ExpressionExecutor::operands`].
    Conjunction {
        /// Which connective.
        op: Connective,
        /// Where the operand list starts.
        start: usize,
        /// How many operands it has.
        len: usize,
    },
    /// A scalar function over a run of [`ExpressionExecutor::operands`].
    Function {
        function: Call,
        /// How the call is written, for the one error message that quotes it.
        ///
        /// Rendered when the pipeline is built rather than when a chunk arrives, because the plan
        /// is here and is not there. It is a short string per function node in the query and it is
        /// built once, which is a different cost from the tree walk's, where the plan is still to
        /// hand and the rendering can wait until the row that fails.
        written: String,
        /// Where the argument list starts.
        start: usize,
        /// How many arguments it has.
        len: usize,
    },
    /// A membership test over a list the query wrote out.
    ///
    /// The binder has no `IN` node: `x IN (1, 2, 3)` arrives as an `OR` of three equalities and
    /// `x NOT IN (1, 2, 3)` as an `AND` of three inequalities. That is the right shape for a binder
    /// to produce, because nothing after it then needs a second set of rules for null, and it is the
    /// wrong shape to run, because it is a pass over the column and an output vector per entry.
    /// This is that shape folded back up, and folding it here rather than after the operands are
    /// pushed is what keeps the equalities from being run anyway.
    InSet {
        /// The step being tested.
        input: usize,
        /// The list, as a set, with the null rule and the direction it is read in.
        members: Members,
    },
    /// A searched `CASE`, whose branches are prepared expressions of their own.
    ///
    /// Nested rather than flattened into the same array because a branch is not evaluated over the
    /// chunk, it is evaluated over the rows no earlier arm claimed, and a step in the outer array
    /// would have no way to say that. The selection threaded form in #57 replaces this whole
    /// variant, and when it does the branches stop being separate arrays.
    Case {
        /// The `WHEN`/`THEN` pairs, in order.
        arms: Vec<PreparedArm>,
        /// The `ELSE`, if there is one. Absent means null.
        otherwise: Option<ExpressionExecutor>,
        /// The columns of the chunk the `ELSE` reads, see [`PreparedArm::then_reads`].
        otherwise_reads: Vec<usize>,
        /// How to answer it as codes, for the shape that can be. Absent means read the values.
        blend: Option<Blend>,
    },
    /// `TRY(x)`, whose operand is a prepared expression of its own because it may have to be run
    /// again one row at a time.
    Try {
        /// The operand.
        inner: Box<ExpressionExecutor>,
    },
    /// A generated column's value, whose operand is a prepared expression of its own so an error
    /// it raises can be told apart and named for the column.
    Generated {
        /// The operand.
        inner: Box<ExpressionExecutor>,
        /// The column, as the error names it.
        column: String,
    },
    /// A tree of decimal arithmetic over columns and literals, run as one loop when the columns'
    /// ranges prove it cannot overflow.
    ///
    /// The fallback is the same tree prepared the ordinary way, nested for the reason a case's
    /// branches are, and it is what runs over a chunk the ranges do not settle.
    Fused {
        /// The program.
        fused: Box<Fused>,
        /// The steps it replaced.
        fallback: Box<ExpressionExecutor>,
    },
    /// A call to a function that takes a lambda, whose body is a prepared expression of its own.
    ///
    /// Nested for the reason a case's branches are: the body does not run over the chunk, it runs
    /// over a chunk with a row per element that [`Lambda`] builds, and a step in the outer array has
    /// no way to say that.
    Lambda {
        /// The steps of the call's other arguments: the list and `list_reduce`'s initial value, or
        /// `invoke`'s parameters.
        inputs: Vec<usize>,
        /// The layout of what the body runs over and what to do with its answers.
        runner: Box<Lambda>,
        /// The body, prepared against the runner's schema.
        body: Box<ExpressionExecutor>,
    },
}

/// One `WHEN`/`THEN` pair of a prepared [`Step::Case`].
#[derive(Debug)]
struct PreparedArm {
    /// The condition.
    when: ExpressionExecutor,
    /// The result if the condition is true.
    then: ExpressionExecutor,
    /// The columns of the chunk the condition reads, in order, which are the only ones cut down to
    /// the rows it runs over.
    when_reads: Vec<usize>,
    /// The columns of the chunk the result reads, in order.
    ///
    /// A branch runs over the rows it claimed, and cutting the chunk down to them used to cut every
    /// column of it. On TPC-H q14 the chunk under the aggregate is six columns and the one arm
    /// reads two, and the `ELSE 0` reads none.
    then_reads: Vec<usize>,
}

/// A `CASE` over text whose every branch is a column or a literal, answered as codes.
///
/// What the general path does with the branches is read their values and write them into a vector of
/// their own, which for a text column out of a Cask file decodes a compressed dictionary block per
/// row and then throws the dictionary away. An operator above that has to work with strings even
/// though every string it sees came out of one dictionary it could have kept.
///
/// It does not have to. The branches here name values rather than compute them, so if they all name
/// values of one dictionary then so does the answer, and the answer is the codes: one code per row
/// copied from the branch that claimed the row, and a literal is one code for all of its rows once
/// the dictionary has been searched for it. Nothing is read and the dictionary comes out the other
/// side, so a group by over the `CASE` groups on codes the way a group by over the bare column does.
///
/// ClickBench 39 is the query this is for. It groups by `CASE WHEN (SearchEngineID = 0 AND
/// AdvEngineID = 0) THEN Referer ELSE '' END` beside `URL`, and writing that one column out as
/// strings was a quarter of the query.
///
/// The shape is narrow on purpose. A branch that computes anything is not here, because then the
/// answer is a value that no dictionary holds. A literal the dictionary does not hold is not here
/// either, for the same reason, and that is decided per dictionary at run time rather than when the
/// expression is prepared. And a `CASE` with no `ELSE` is not here, because the rows nothing claims
/// are null and a null is not a code.
#[derive(Debug)]
struct Blend {
    /// Where each branch takes its value from: one per arm in order, and the `ELSE` last.
    branches: Vec<Branch>,
    /// The literals the branches name, each with the search that finds it in a dictionary.
    literals: Vec<(String, Lookup)>,
}

/// Where one branch of a [`Blend`] takes its value from.
#[derive(Debug, Clone, Copy)]
enum Branch {
    /// A column of the chunk, by resolved position. Its rows keep the codes they arrived with.
    Column(usize),
    /// The literal at this index of [`Blend::literals`]. Its rows all get one code.
    Literal(usize),
}

/// The per chunk working space of one [`ExpressionExecutor`].
///
/// One per pipeline instance and never shared, which is the mutable half of the split the module
/// documentation describes. It is handed back in rather than made inside [`ExpressionExecutor::evaluate`] so
/// that the array of slots survives from one chunk to the next instead of being allocated a hundred
/// thousand times over a scan.
#[derive(Debug, Default)]
pub struct ExpressionState {
    /// What each step produced, or `None` for a step that produces nothing and for one that has not
    /// run yet.
    slots: Vec<Option<Vector>>,
    /// What each connective step has learned about its operands, indexed by step.
    ///
    /// Empty for every step that is not a connective and for a connective a filter has not reached
    /// yet, since it is built the first time one runs and the shape it needs is not known before
    /// then. This is the mutable half of the adaptive ordering and it is here rather than in
    /// [`ExpressionExecutor`] because a prepared expression is shared by every thread running the pipeline.
    orders: Vec<Option<Ordering>>,
}

impl ExpressionExecutor {
    /// Prepares `exprs` against `schema`.
    ///
    /// # Errors
    ///
    /// If a column reference names a binding the schema does not have, or if an aggregate appears
    /// where an ordinary expression was expected. Both are failures of the plan rather than of the
    /// data, which is why they are found here, once, rather than on some chunk in the middle of a
    /// scan.
    pub fn new(
        plan: &impl crate::ExecutionInput,
        exprs: &[ExprRef],
        schema: &BoundSchema,
    ) -> Result<Self> {
        Self::build(plan, exprs, schema, false)
    }

    /// Prepares expressions whose caller can evaluate a shared expression graph as one unit.
    pub fn shared(
        plan: &impl crate::ExecutionInput,
        exprs: &[ExprRef],
        schema: &BoundSchema,
    ) -> Result<Self> {
        Self::build(plan, exprs, schema, true)
    }

    fn build(
        plan: &impl crate::ExecutionInput,
        exprs: &[ExprRef],
        schema: &BoundSchema,
        share: bool,
    ) -> Result<Self> {
        Self::built(plan, exprs, schema, share, true)
    }

    fn built(
        plan: &impl crate::ExecutionInput,
        exprs: &[ExprRef],
        schema: &BoundSchema,
        share: bool,
        fuse: bool,
    ) -> Result<Self> {
        let mut prepared = Self {
            steps: Vec::new(),
            types: Vec::new(),
            spans: Vec::new(),
            operands: Vec::new(),
            last_use: Vec::new(),
            roots: Vec::new(),
            last_root: Vec::new(),
            strings: Vec::new(),
            shared: HashMap::new(),
            share,
            fuse,
            time_zone: SessionTimeZone::default(),
        };
        for &expr in exprs {
            let root = prepared.push(plan, expr, schema)?;
            prepared.roots.push(root);
        }
        prepared.last_use = prepared.last_uses();
        prepared.last_root = prepared.last_roots();
        prepared.strings =
            (0..prepared.steps.len()).map(|step| prepared.on_strings(step)).collect();
        Ok(prepared)
    }

    /// Uses the zone of the session that owns this prepared expression.
    #[must_use]
    pub fn in_session(mut self, session: &Session) -> Self {
        self.set_time_zone(session.session_time_zone());
        self
    }

    /// Sets the zone here and in every lambda body, which is prepared before the session is known.
    fn set_time_zone(&mut self, time_zone: SessionTimeZone) {
        self.time_zone = time_zone;
        for step in &mut self.steps {
            match step {
                Step::Lambda { body, .. } => body.set_time_zone(time_zone),
                Step::Fused { fallback, .. } => fallback.set_time_zone(time_zone),
                Step::Generated { inner, .. } | Step::Try { inner } => {
                    inner.set_time_zone(time_zone)
                }
                Step::Case { arms, otherwise, .. } => {
                    for arm in arms {
                        arm.when.set_time_zone(time_zone);
                        arm.then.set_time_zone(time_zone);
                    }
                    if let Some(otherwise) = otherwise {
                        otherwise.set_time_zone(time_zone);
                    }
                }
                _ => {}
            }
        }
    }

    /// Which step is the last to read each step, computed once when the expression is prepared.
    ///
    /// A root is never freed, because the whole point of running the array was to produce it. A
    /// step nothing reads and that is not a root cannot happen, since every step is pushed by the
    /// node that wanted it, but saying `usize::MAX` rather than asserting that keeps this a fact
    /// about the array rather than a claim about the builder.
    fn last_uses(&self) -> Vec<usize> {
        let mut last = vec![usize::MAX; self.steps.len()];
        for index in 0..self.steps.len() {
            self.for_each_operand(index, |operand| last[operand] = index);
        }
        for &root in &self.roots {
            last[root] = usize::MAX;
        }
        last
    }

    /// Which entries of [`roots`](Self::roots) are the last to name their step. See
    /// [`last_root`](Self::last_root).
    ///
    /// A projection has a handful of roots, so this compares each against the ones after it rather
    /// than building a map. It runs once per prepared expression.
    fn last_roots(&self) -> Vec<bool> {
        (0..self.roots.len()).map(|at| !self.roots[at + 1..].contains(&self.roots[at])).collect()
    }

    /// Whether a step reads or produces strings and does work on them.
    ///
    /// A cast, a comparison, a function or a list test, and not a column, a constant or a
    /// connective, which move no string data. A `CASE` or a lambda is left to the steps inside it.
    fn on_strings(&self, index: usize) -> bool {
        let text = |ty: &LogicalType| matches!(ty, LogicalType::Varchar | LogicalType::Blob);
        if !matches!(
            self.steps[index],
            Step::Cast { .. } | Step::Compare { .. } | Step::Function { .. } | Step::InSet { .. }
        ) {
            return false;
        }
        let mut read = text(&self.types[index]);
        self.for_each_operand(index, |operand| read |= text(&self.types[operand]));
        read
    }

    /// Visits the steps one step reads, whatever shape its operands are held in.
    fn for_each_operand(&self, index: usize, mut visit: impl FnMut(usize)) {
        match &self.steps[index] {
            // A case's branches are arrays of their own and read nothing out of this one, and a
            // fused tree reads its columns straight out of the chunk.
            Step::Column(_)
            | Step::Constant(_)
            | Step::Case { .. }
            | Step::Fused { .. }
            | Step::Try { .. }
            | Step::Generated { .. } => {}
            Step::Cast { input, .. } | Step::InSet { input, .. } => visit(*input),
            Step::Lambda { inputs, .. } => inputs.iter().for_each(|&input| visit(input)),
            Step::Compare { left, right, .. } => {
                visit(*left);
                visit(*right);
            }
            Step::Conjunction { start, len, .. } | Step::Function { start, len, .. } => {
                for &operand in &self.operands[*start..*start + *len] {
                    visit(operand);
                }
            }
        }
    }

    /// Prepares one expression, which is the common case and saves the caller a slice.
    ///
    /// # Errors
    ///
    /// Whatever [`ExpressionExecutor::new`] reports.
    pub fn one(
        plan: &impl crate::ExecutionInput,
        expr: ExprRef,
        schema: &BoundSchema,
    ) -> Result<Self> {
        Self::new(plan, &[expr], schema)
    }

    /// Working space sized for this expression.
    #[must_use]
    pub fn scratch(&self) -> ExpressionState {
        ExpressionState {
            slots: (0..self.steps.len()).map(|_| None).collect(),
            orders: (0..self.steps.len()).map(|_| None).collect(),
        }
    }

    /// How many expressions this was built from.
    #[must_use]
    pub fn len(&self) -> usize {
        self.roots.len()
    }

    /// Whether it was built from no expressions at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.roots.is_empty()
    }

    /// How many of the steps do something to a row.
    ///
    /// A column reference and a literal are not among them. A column reference computes nothing at
    /// all, which is what makes a step that names one free rather than a copy, and a literal is
    /// materialized once for the whole chunk rather than once a row. What is left is a pass over
    /// the rows each, so this is roughly what one row costs, counted in the same unit the scan's
    /// own reading of that row is counted in.
    ///
    /// What reads it is the scan, through the weight an operator reports to the pipeline. See
    /// `Stream::weight`.
    #[must_use]
    pub fn passes(&self) -> usize {
        self.steps
            .iter()
            .filter(|step| !matches!(step, Step::Column(_) | Step::Constant(_)))
            .count()
    }

    /// Check the actual prepared implementations and every operand, including
    /// siblings in the same projection. Only the first argument of a call may
    /// vary. The final narrowing cast can still fail on a large text length.
    #[must_use]
    pub fn supports_read_ahead(&self) -> bool {
        self.steps.iter().enumerate().all(|(at, step)| match step {
            Step::Column(_) | Step::Constant(_) => true,
            Step::Cast { input, try_cast: false, .. } => {
                matches!(self.steps[*input], Step::Function { .. })
                    && self.types[*input] == LogicalType::BigInt
                    && self.types[at] == LogicalType::Integer
            }
            Step::Function { function, start, len, .. } => {
                let args = &self.operands[*start..*start + *len];
                if !args
                    .iter()
                    .skip(1)
                    .all(|&arg| matches!(&self.steps[arg], Step::Constant(v) if !v.is_null()))
                {
                    return false;
                }
                let inputs: Vec<_> = args.iter().map(|&arg| &self.types[arg]).collect();
                let returns = &self.types[at];
                match function {
                    Call::Intrinsic(call) => {
                        call.implementation.supports_read_ahead(&inputs, returns)
                    }
                    Call::Registered(call) => {
                        let properties = call.descriptor().properties();
                        properties.volatility == crate::function::Volatility::Immutable
                            && !properties.side_effects
                            && properties.parallel_safe
                            && properties.retry_safe
                            && call.scalar().is_ok_and(|f| f.supports_read_ahead(&inputs, returns))
                    }
                }
            }
            _ => false,
        })
    }

    /// Evaluates every expression over `chunk`, appending one vector each to `out`.
    ///
    /// Appends rather than returns a `Vec`, so a caller in a loop reuses one buffer.
    ///
    /// # Errors
    ///
    /// Anything a kernel reports, on the first expression that reports it.
    pub fn evaluate(
        &self,
        chunk: &Chunk,
        scratch: &mut ExpressionState,
        out: &mut Vec<Vector>,
    ) -> Result<()> {
        self.run(chunk, scratch)?;
        for (at, &root) in self.roots.iter().enumerate() {
            // The one place a column is copied, and it is copied because the caller is taking
            // ownership of a vector that has to outlive the chunk it came from. `SELECT a` is that
            // shape and a projection of a bare column is the only expression where it happens.
            match self.steps[root] {
                Step::Column(position) => out.push(chunk.column(position)?.clone()),
                _ if self.last_root[at] => {
                    out.push(scratch.slots[root].take().ok_or_else(|| missing(root))?);
                }
                _ => {
                    out.push(scratch.slots[root].as_ref().ok_or_else(|| missing(root))?.clone());
                }
            }
        }
        Ok(())
    }

    /// [`evaluate`](Self::evaluate) for a caller that is done with `chunk`, which a projection is.
    ///
    /// Every step has run before a root is handed over, so nothing reads the chunk after that and a
    /// root that is a bare column can take the column rather than copy it. A column named by more
    /// than one root is copied for all but the last of them. `SELECT *` into a table is all bare
    /// columns, and copying them was most of what its projection did.
    ///
    /// # Errors
    ///
    /// Whatever [`evaluate`](Self::evaluate) reports.
    pub fn evaluate_taking(
        &self,
        chunk: Chunk,
        scratch: &mut ExpressionState,
        out: &mut Vec<Vector>,
    ) -> Result<()> {
        self.run(&chunk, scratch)?;
        self.hand_over(chunk, scratch, out)
    }

    /// Run one scalar call with literal arguments once per row, alongside bare
    /// input columns. Only the arguments are reusable, never the result.
    ///
    /// Returns None before executing anything if a row could need other work.
    /// A later error accompanies the completed prefix. The caller must be able
    /// to consume that prefix without stopping partway through the input.
    ///
    /// # Errors
    ///
    /// Cancellation, failure on the first row, or failure assembling the result.
    pub fn project_repeated_call(
        &self,
        chunk: &Chunk,
        scratch: &mut ExpressionState,
        cancel: &Cancel,
    ) -> Result<Option<(Chunk, Option<Error>)>> {
        // Even slicing an unused input can fail (external text). Only bypass
        // slicing and rebuilding columns with infallible integer storage.
        if chunk.kept().is_some()
            || chunk.is_empty()
            || !chunk.columns().iter().all(|v| {
                v.form() == Form::Flat
                    && matches!(v.logical_type(), LogicalType::Integer | LogicalType::BigInt)
            })
        {
            return Ok(None);
        }
        let mut calls = self.roots.iter().copied().filter(
            |&i| !matches!(self.steps[i], Step::Column(position) if position < chunk.width()),
        );
        let Some(root) = calls.next() else { return Ok(None) };
        let Step::Function { start, len, .. } = self.steps[root] else { return Ok(None) };
        let args = &self.operands[start..start + len];
        if calls.next().is_some()
            || !args.iter().all(|&i| matches!(self.steps[i], Step::Constant(_)))
        {
            return Ok(None);
        }

        let one = Chunk::with_rows(Vec::new(), 1)?;
        scratch.slots.clear();
        scratch.slots.resize_with(self.steps.len(), || None);
        for &arg in args {
            self.run_step(arg, &one, scratch)?;
        }
        let mut result = Builder::new(self.types[root].clone(), 0);
        let mut append = || {
            let value = self.compute_step(root, &one, scratch)?.ok_or_else(|| missing(root))?;
            result.push(&value.try_value_at(0)?)
        };
        let mut failed = None;
        for row in 0..chunk.len() {
            cancel.check()?;
            if let Err(error) = append() {
                if row == 0 {
                    return Err(error);
                }
                failed = Some(error);
                break;
            }
        }
        scratch.slots.clear();
        let rows = result.len();
        let mut columns = Vec::with_capacity(self.len());
        for &index in &self.roots {
            columns.push(match self.steps[index] {
                Step::Column(position) => chunk.column(position)?.slice(0, rows)?,
                _ => result.finish()?,
            });
        }
        Ok(Some((Chunk::with_rows(columns, rows)?, failed)))
    }

    /// Run every step while keeping the input available on failure.
    /// Call [`Projection::finish`] to transfer the output columns on success.
    ///
    /// # Errors
    ///
    /// Anything a kernel reports.
    pub fn project<'a, 'b>(
        &'a self,
        chunk: &'b mut Chunk,
        scratch: &'a mut ExpressionState,
    ) -> Result<Projection<'a, 'b>> {
        self.run(chunk, scratch)?;
        Ok(Projection { program: self, chunk, scratch })
    }

    /// The second half of [`evaluate_taking`](Self::evaluate_taking), after
    /// [`Self::run`] ran over the same chunk.
    ///
    /// # Errors
    ///
    /// An internal error if a root has no answer in `scratch`.
    fn hand_over(
        &self,
        chunk: Chunk,
        scratch: &mut ExpressionState,
        out: &mut Vec<Vector>,
    ) -> Result<()> {
        let width = chunk.width();
        let mut columns: Vec<Option<Vector>> = chunk.into_columns().into_iter().map(Some).collect();
        let mut uses = vec![0usize; width];
        for &root in &self.roots {
            if let Step::Column(position) = self.steps[root]
                && position < width
            {
                uses[position] += 1;
            }
        }
        for (at, &root) in self.roots.iter().enumerate() {
            if let Step::Column(position) = self.steps[root] {
                let missing = || {
                    Error::internal(format!(
                        "column {position} of a chunk that has {width} columns"
                    ))
                };
                let slot = columns.get_mut(position).ok_or_else(missing)?;
                let left = &mut uses[position];
                *left -= 1;
                let column = if *left == 0 { slot.take() } else { slot.clone() };
                out.push(column.ok_or_else(missing)?);
                continue;
            }
            if self.last_root[at] {
                out.push(scratch.slots[root].take().ok_or_else(|| missing(root))?);
            } else {
                out.push(scratch.slots[root].as_ref().ok_or_else(|| missing(root))?.clone());
            }
        }
        Ok(())
    }

    /// Evaluates a single expression over `chunk`, handing back a reference to the answer.
    ///
    /// A reference rather than a vector, because the caller of this is a filter, which reads the
    /// flags to build a selection and then drops them. Nothing about that wants ownership, and a
    /// predicate that is a bare column reference, which `WHERE flag` is, would otherwise copy the
    /// column to hand it over.
    ///
    /// # Errors
    ///
    /// Anything a kernel reports, and an internal error if this was not built from exactly one
    /// expression.
    pub fn evaluate_one<'s>(
        &'s self,
        chunk: &'s Chunk,
        scratch: &'s mut ExpressionState,
    ) -> Result<&'s Vector> {
        let [root] = self.roots[..] else {
            return Err(Error::internal(format!(
                "evaluate_one over a prepared expression of {} roots",
                self.roots.len()
            )));
        };
        self.run(chunk, scratch)?;
        self.operand(root, chunk, &scratch.slots)
    }

    /// Evaluates a single expression as a filter, handing back the rows it keeps.
    ///
    /// The difference between this and [`evaluate_one`](Self::evaluate_one) followed by
    /// [`selection`] is the whole of what a threaded filter is. An `AND` evaluated as an expression
    /// runs every conjunct over every row and then combines the flag vectors, so a predicate of four
    /// conjuncts that each pass a fifth of the rows does five times the work of one that stops
    /// looking at a row as soon as a conjunct rejects it. TPC-H Q6 is exactly that predicate.
    ///
    /// So the conjuncts of a top level `AND` are run one at a time, each over the rows the ones
    /// before it left, and the moment nothing is left the rest of the predicate is not run at all.
    /// The order they run in starts as the order the plan gives and then moves, because which
    /// conjunct is worth running first is a question about the data and the scan is the thing
    /// holding the answer. The `ordering` module has what is measured and how.
    ///
    /// A top level `OR` is threaded the same way against the complement. A row the first branch
    /// accepts is a row the filter keeps whatever the rest of the predicate says about it, so each
    /// branch is run over the rows no branch before it accepted, and the moment every row has been
    /// accepted the rest of the predicate is not run either. That is the mirror of the `AND` case
    /// and not an approximation of it: the answer is the same set of rows, because `OR` over three
    /// valued logic is true wherever any branch is true and nothing a later branch says can take a
    /// row back. It is worth less than the `AND` case in practice, since an `OR` of selective
    /// branches leaves almost every row in play for the branch after, and it is worth having anyway
    /// because the cost of finding that out is one merge per branch.
    ///
    /// What is threaded is the operand's own comparison rather than the whole of its subtree. A
    /// conjunct of `a + b > 5` still adds over the whole chunk, because the scalar kernels take a
    /// vector rather than a selection, and it is the comparison and everything downstream of it that
    /// reads only the rows still in play. An operand that is a bare column or a function produces
    /// flags over the chunk and is narrowed with [`refine_flags`], which is what keeps one awkward
    /// operand from putting the others back on the unthreaded path. An operand that is itself a
    /// connective recurses, so the two conjuncts of each half of `(a AND b) OR (c AND d)` are
    /// threaded the same way the halves are.
    ///
    /// None of this is available to a projection. `SELECT a > 5 AND b LIKE 'x%'` wants a value per
    /// row and the rows a selection dropped have no value in it, so [`evaluate`](Self::evaluate) and
    /// [`evaluate_one`](Self::evaluate_one) evaluate the whole tree over the whole chunk and combine
    /// flags. The two are separate entry points picked when the pipeline is built rather than one
    /// path with a flag in it, because conflating them is a wrong answer rather than a slow one.
    ///
    /// # Errors
    ///
    /// Anything a kernel reports, and an internal error if this was not built from exactly one
    /// expression.
    pub fn evaluate_filter(
        &self,
        chunk: &Chunk,
        scratch: &mut ExpressionState,
    ) -> Result<Selection> {
        let [root] = self.roots[..] else {
            return Err(Error::internal(format!(
                "evaluate_filter over a prepared expression of {} roots",
                self.roots.len()
            )));
        };
        scratch.slots.clear();
        scratch.slots.resize_with(self.steps.len(), || None);
        // A predicate that is not a connective at all is the same walk over one operand, which is
        // where [`thread`](Self::thread) starts: it runs the tree and turns the flags into a
        // selection, with no narrowing to do because nothing has narrowed anything yet.
        self.thread(root, 0, chunk, scratch, None)
    }

    /// How many operands the top level `AND` of a filter has, or `None` when it has no such `AND`.
    ///
    /// Operand `i` is the `i`th child of the conjunction in the plan, which is the numbering
    /// [`evaluate_settled`](Self::evaluate_settled) takes. `None` as well for an expression built
    /// to share its steps, since a step an operand shares with a later one is a step that has to run
    /// whether or not the first operand does.
    #[must_use]
    pub fn conjuncts(&self) -> Option<usize> {
        let [root] = self.roots[..] else { return None };
        match self.steps[root] {
            Step::Conjunction { op: Connective::And, len, .. } if !self.share => Some(len),
            _ => None,
        }
    }

    /// [`evaluate_filter`](Self::evaluate_filter) with some operands of the top level `AND` known
    /// to hold on every row of the chunk, which are not run at all.
    ///
    /// `settled[i]` is operand `i` in the numbering of [`conjuncts`](Self::conjuncts). What settles
    /// one is the caller's business and it has to be a proof: an operand left out here is an
    /// operand that keeps every row, nulls included, so a caller that is wrong about it gets rows
    /// the query threw away. A scan knows it from the bounds of the part it read.
    ///
    /// # Errors
    ///
    /// As [`evaluate_filter`](Self::evaluate_filter).
    pub fn evaluate_settled(
        &self,
        chunk: &Chunk,
        scratch: &mut ExpressionState,
        settled: &[bool],
    ) -> Result<Selection> {
        if self.conjuncts() != Some(settled.len()) || !settled.contains(&true) {
            return self.evaluate_filter(chunk, scratch);
        }
        let [root] = self.roots[..] else {
            return Err(Error::internal("a settled filter over several roots"));
        };
        scratch.slots.clear();
        scratch.slots.resize_with(self.steps.len(), || None);
        self.branches(root, 0, chunk, scratch, None, settled)
    }

    /// The operands of one connective, run in order, each over the rows the ones before it left.
    ///
    /// `live` is the rows this connective has to decide about and `None` means every row of the
    /// chunk, which is not the same as a selection of all of them: it lets the first operand take
    /// the unthreaded kernel rather than a pass over an identity selection. The answer is the rows
    /// out of `live` the connective is true for.
    ///
    /// The walk is the same for both connectives and only the bookkeeping differs. `AND` carries the
    /// rows every operand so far has kept, so each answer replaces it. `OR` starts out running every
    /// operand over all of `live` and adding up what they accept. Once more than half of `live` is
    /// accepted it carries the rows no operand so far has accepted instead, so each answer comes out
    /// of it and the rows the connective keeps are the ones that went missing along the way.
    ///
    /// The `OR` used to carry the missing rows from the first operand on, and on q19 at SF1 writing
    /// out that complement and cutting it down again after each operand cost twice what the
    /// comparisons did. An operand that runs over rows an earlier one accepted costs extra only in
    /// proportion to those rows, where the rows not yet accepted are a pass over nearly all of them
    /// for every operand while few are accepted.
    ///
    /// The operand is not `steps[begin..=operand]` evaluated and then narrowed. Its subtree is run
    /// over the whole chunk and it is the operand itself that reads only the rows in play, except
    /// where the operand is another connective, which recurses and threads its own operands from
    /// here rather than falling back to a flag vector. That is what makes `(a AND b) OR (c AND d)`
    /// four threaded comparisons rather than two threaded ones and two flag passes.
    fn branches(
        &self,
        index: usize,
        begin: usize,
        chunk: &Chunk,
        scratch: &mut ExpressionState,
        live: Option<&Selection>,
        settled: &[bool],
    ) -> Result<Selection> {
        let Step::Conjunction { op, start, len } = self.steps[index] else {
            return Err(Error::internal("a connective walk over a step that is not a connective"));
        };
        let operands = &self.operands[start..start + len];
        let rows = chunk.len();
        // Out of the scratch for the length of the walk, because the walk runs steps and running a
        // step wants the scratch. It goes back at the end, which is also where it learns. A walk
        // that fails leaves the slot empty and the next chunk starts the connective over, which is
        // a history lost on a query that is about to stop running anyway.
        let mut order = scratch.orders[index]
            .take()
            .unwrap_or_else(|| Ordering::new(op, self.weights(operands, begin)));
        let mut carried: Option<Selection> = live.cloned();
        // What an `OR` has accepted while its operands still run over all of `live`, and `None` once
        // it carries the rows not yet accepted instead.
        let mut accepted = matches!(op, Connective::Or).then(Selection::empty);
        // The operands already answered as the other end of a range, see [`Self::range`], or as a
        // mask, see [`Self::masked`].
        let mut ranged: u128 = 0;
        if matches!(op, Connective::And)
            && live.is_none()
            && let Some((kept, answered)) = self.masked(operands, settled, &mut order, chunk)?
        {
            ranged = answered;
            carried = Some(kept);
        }
        for slot in 0..len {
            if carried.as_ref().is_some_and(Selection::is_empty) {
                break;
            }
            let which = order.at(slot);
            // Known to keep every row, so running it would hand back the rows it was given.
            if settled.get(which) == Some(&true) || (which < 128 && (ranged >> which) & 1 == 1) {
                continue;
            }
            let operand = operands[which];
            // The array is in post order and an operand's whole subtree sits between the operand
            // before it and the operand itself, which is a range the run order cannot move. That is
            // what lets the operands run in any order at all without a second structure to say
            // where each one starts.
            let from = if which == 0 { begin } else { operands[which - 1] + 1 };
            let given = carried.as_ref().map_or(rows, Selection::len);
            let fused = match op {
                Connective::And => {
                    self.range(operands, which, settled, ranged, chunk, scratch, carried.as_ref())?
                }
                Connective::Or => None,
            };
            let answered = match fused {
                Some((other, answered)) => {
                    ranged |= 1 << other;
                    order.observed(other, given, answered.len());
                    answered
                }
                None => self.thread(operand, from, chunk, scratch, carried.as_ref())?,
            };
            order.observed(which, given, answered.len());
            carried = match (op, accepted.take()) {
                (Connective::And, _) => Some(answered),
                (Connective::Or, Some(held)) => {
                    let held = held.union(&answered);
                    if held.len() * 2 > given {
                        Some(
                            carried
                                .map_or_else(|| held.complement(rows), |live| live.without(&held)),
                        )
                    } else {
                        accepted = Some(held);
                        carried
                    }
                }
                (Connective::Or, None) => Some(
                    carried.map_or_else(|| answered.complement(rows), |c| c.without(&answered)),
                ),
            };
            // Keep a shared step alive when a later operand still reads it.
            for step in from..=operand {
                if self.last_use[step] <= operand {
                    scratch.slots[step] = None;
                }
            }
        }
        order.relearn();
        scratch.orders[index] = Some(order);
        if let Some(held) = accepted {
            return Ok(held);
        }
        Ok(match (op, carried) {
            // A connective with no operands, which the binder does not build and which is answered
            // here rather than left to index arithmetic: an empty `AND` is every row and an empty
            // `OR` is none.
            (Connective::And, None) => live.cloned().unwrap_or_else(|| Selection::identity(rows)),
            (Connective::And, Some(kept)) => kept,
            (Connective::Or, None) => Selection::empty(),
            (Connective::Or, Some(missed)) => match live {
                None => missed.complement(rows),
                Some(live) => live.without(&missed),
            },
        })
    }

    /// Operand `which` of an `AND` and another operand of it answered together, when the two are a
    /// low and a high bound on the same column, as the other operand and the rows the two keep.
    ///
    /// `l_shipdate >= date '1994-01-01' and l_shipdate < date '1995-01-01'` is two comparisons that
    /// each keep most of a chunk and together keep a seventh of it, so running one and then the
    /// other walks most of the chunk twice and builds a selection of most of it in between. Here it
    /// is one pass with one test a row, see [`crate::predicate::select_range`]. The plan does not change
    /// and neither does the order the operands learn, since both of them are told what the pair
    /// kept. `None` when there is no such pair, when the column has a form the range has no loop
    /// for, and for steps built to be shared, whose slots a later operand may read.
    #[expect(clippy::too_many_arguments, reason = "the walk's state, handed over as it stands")]
    fn range(
        &self,
        operands: &[usize],
        which: usize,
        settled: &[bool],
        ranged: u128,
        chunk: &Chunk,
        scratch: &ExpressionState,
        live: Option<&Selection>,
    ) -> Result<Option<(usize, Selection)>> {
        if self.share {
            return Ok(None);
        }
        let Some((column, low)) = self.bound(operands[which]) else { return Ok(None) };
        let Some(other) = (0..operands.len().min(128)).find(|&other| {
            other != which
                && settled.get(other) != Some(&true)
                && (ranged >> other) & 1 == 0
                && self.bound(operands[other]) == Some((column, !low))
        }) else {
            return Ok(None);
        };
        let (lower, upper) = if low {
            (operands[which], operands[other])
        } else {
            (operands[other], operands[which])
        };
        let (Some((left, lower)), Some((_, upper))) = (self.end(lower), self.end(upper)) else {
            return Ok(None);
        };
        let values = self.operand(left, chunk, &scratch.slots)?;
        let live = live.map(Selection::indices);
        Ok(crate::predicate::select_range(values, lower, upper, live).map(|kept| (other, kept)))
    }

    /// The operands of an `AND` that compare an integer column with a literal, answered together a
    /// mask word for each 64 rows, as the rows they keep and which operands those were.
    ///
    /// The operands are grouped by column, so `l_discount >= 0.05 AND l_discount <= 0.07` is one
    /// pass over the column, and the columns go in the order the connective has learned, so the one
    /// that keeps the fewest rows goes first and the ones after it skip the blocks it left empty.
    /// See [`crate::predicate::mask_within`] for why a mask rather than a list of rows. Once the rows
    /// left are fewer than one in [`MASK_FLOOR`] the rest are left to the threaded walk, because a
    /// block with one row in it is read whole here and a list reads only that row.
    ///
    /// A comparison of two columns of the chunk, `l_commitdate < l_receiptdate` in q12, narrows the
    /// same mask through [`crate::predicate::mask_against`] as a pass of its own, so q12's range and its
    /// two date comparisons come out as rows once rather than three times.
    ///
    /// `None` when fewer than two passes would be made, since one is a single pass already, and for
    /// steps built to be shared, whose slots a later operand may read.
    fn masked(
        &self,
        operands: &[usize],
        settled: &[bool],
        order: &mut Ordering,
        chunk: &Chunk,
    ) -> Result<Option<(Selection, u128)>> {
        if self.share || chunk.is_empty() {
            return Ok(None);
        }
        // Each column compared with literals, by its place in the chunk, with the operands that
        // compare it, and each comparison of two columns on its own.
        let mut columns: Vec<(Masking, Vec<usize>)> = Vec::new();
        for slot in 0..operands.len().min(128) {
            let which = order.at(slot);
            if which >= 128 || settled.get(which) == Some(&true) {
                continue;
            }
            if let Some(pair) = self.pairing(operands[which]) {
                columns.push((pair, vec![which]));
                continue;
            }
            let Some(column) = self.masking(operands[which]) else { continue };
            let within = Masking::Within(column);
            match columns.iter_mut().find(|(at, _)| *at == within) {
                Some((_, those)) => those.push(which),
                None => columns.push((within, vec![which])),
            }
        }
        if columns.len() < 2 {
            return Ok(None);
        }
        let rows = chunk.len();
        let mut words = vec![0_u64; rows.div_ceil(64)];
        let mut kept = rows;
        let mut fresh = true;
        let mut answered: u128 = 0;
        for (column, those) in &columns {
            if kept.saturating_mul(MASK_FLOOR) < rows {
                break;
            }
            let left = match *column {
                Masking::Within(column) => {
                    let bounds: Vec<crate::predicate::Bound<'_>> = those
                        .iter()
                        .filter_map(|&which| self.end(operands[which]).map(|(_, bound)| bound))
                        .collect();
                    if bounds.len() != those.len() {
                        continue;
                    }
                    let values = chunk.column(column)?;
                    crate::predicate::mask_within(values, &bounds, &mut words, fresh)
                }
                Masking::Against(op, left, right) => {
                    let (left, right) = (chunk.column(left)?, chunk.column(right)?);
                    crate::predicate::mask_against(op, left, right, &mut words, fresh)
                }
            };
            let Some(left) = left else { continue };
            for &which in those {
                order.observed(which, kept, left);
                answered |= 1 << which;
            }
            kept = left;
            fresh = false;
        }
        if fresh {
            return Ok(None);
        }
        Ok(Some((crate::predicate::mask_selection(words, kept), answered)))
    }

    /// The comparison and the places in the chunk of the two columns an operand compares with each
    /// other, which [`crate::predicate::mask_against`] may take.
    fn pairing(&self, operand: usize) -> Option<Masking> {
        let Step::Compare { op, left, right, .. } = &self.steps[operand] else { return None };
        let (Step::Column(one), Step::Column(other)) = (&self.steps[*left], &self.steps[*right])
        else {
            return None;
        };
        if self.types[*left] != self.types[*right] || op.is_total() {
            return None;
        }
        Some(Masking::Against(*op, *one, *other))
    }

    /// The place in the chunk of the column an operand compares with a literal, when the comparison
    /// is one [`crate::predicate::mask_within`] takes.
    fn masking(&self, operand: usize) -> Option<usize> {
        let Step::Compare { op, left, right, .. } = &self.steps[operand] else { return None };
        let (Step::Column(column), Step::Constant(value)) =
            (&self.steps[*left], &self.steps[*right])
        else {
            return None;
        };
        if value.is_null() || self.types[*left] != self.types[*right] {
            return None;
        }
        matches!(
            op,
            Comparison::Equal
                | Comparison::Less
                | Comparison::LessOrEqual
                | Comparison::Greater
                | Comparison::GreaterOrEqual
        )
        .then_some(*column)
    }

    /// The column a comparison of a column with a literal reads, and whether the literal is where
    /// the column's values start (`>`, `>=`) or where they end (`<`, `<=`).
    fn bound(&self, operand: usize) -> Option<(usize, bool)> {
        let Step::Compare { op, left, right, .. } = &self.steps[operand] else { return None };
        let (Step::Column(column), Step::Constant(value)) =
            (&self.steps[*left], &self.steps[*right])
        else {
            return None;
        };
        if value.is_null() || self.types[*left] != self.types[*right] {
            return None;
        }
        match op {
            Comparison::Greater | Comparison::GreaterOrEqual => Some((*column, true)),
            Comparison::Less | Comparison::LessOrEqual => Some((*column, false)),
            _ => None,
        }
    }

    /// The column step of a comparison [`Self::bound`] accepted, and its end of the range.
    fn end(&self, operand: usize) -> Option<(usize, crate::predicate::Bound<'_>)> {
        let Step::Compare { op, left, right, held } = &self.steps[operand] else { return None };
        let Step::Constant(value) = &self.steps[*right] else { return None };
        Some((*left, crate::predicate::Bound { op: *op, value, held: held.as_ref() }))
    }

    /// What each operand of a connective costs to run over a chunk, for the ordering to divide by.
    ///
    /// An operand costs what its whole subtree costs, which is the steps from where the operand
    /// before it ended up to the operand itself.
    fn weights(&self, operands: &[usize], begin: usize) -> Vec<f64> {
        let mut costs = Vec::with_capacity(operands.len());
        let mut from = begin;
        for &operand in operands {
            costs.push((from..=operand).map(|step| self.weight(step)).sum());
            from = operand + 1;
        }
        costs
    }

    /// Roughly what one step costs to run over a chunk, against a comparison of two fixed width
    /// columns as the unit.
    ///
    /// A ranking rather than a prediction. Nothing downstream reads the number itself, only which
    /// of two of them is larger, and the differences that decide an order are the big ones: a
    /// column reference costs nothing because it is read in place, a string function costs many
    /// times what an integer comparison costs, and a comparison over a variable length type costs
    /// several times what the same comparison over a fixed width one costs. Everything finer than
    /// that is below the noise of what the window is measuring anyway.
    fn weight(&self, index: usize) -> f64 {
        match &self.steps[index] {
            // Read straight out of the chunk at the point an operand is wanted, so there is no step
            // to run and nothing to charge for.
            Step::Column(_) => 0.0,
            // One vector built per chunk, however many rows the chunk has.
            Step::Constant(_) => 0.25,
            // The operands carry the cost of a connective, and they are steps of their own.
            Step::Conjunction { .. } => 0.0,
            Step::Cast { input, .. } => 2.0 * touching(&self.types[*input]),
            Step::Compare { left, .. } => touching(&self.types[*left]),
            // One hash and one probe a row, whatever the list holds, which is the point of it. It
            // is dearer than a comparison and much cheaper than the chain of them it replaced.
            Step::InSet { input, .. } => 2.0 * touching(&self.types[*input]),
            Step::Function { start, len, .. } => {
                let widest = self.operands[*start..*start + *len]
                    .iter()
                    .map(|&argument| touching(&self.types[argument]))
                    .fold(1.0, f64::max);
                4.0 * widest
            }
            // A branch per arm, each of which is a prepared expression of its own that this does
            // not look inside. Charging for the arms alone understates it and says the right thing
            // about the order, which is that a `CASE` is not what you want in front.
            Step::Case { arms, .. } => 4.0 * arms.len() as f64,
            // The operand once, which is what it costs on every chunk that raises nothing.
            Step::Try { inner } | Step::Generated { inner, .. } => {
                (0..inner.steps.len()).map(|step| inner.weight(step)).sum()
            }
            // A run of the body per element, which is several a row, and a list to take apart and
            // put back together around it.
            Step::Lambda { .. } => 16.0,
            // An integer operation a row per node and no check, which is a quarter of what the
            // function steps it replaced cost each.
            Step::Fused { fused, .. } => fused.len() as f64,
        }
    }

    /// One operand of a connective, over the rows it is still worth asking about.
    ///
    /// `begin` is the first step of the operand's subtree, which the caller knows because the steps
    /// are in post order.
    fn thread(
        &self,
        index: usize,
        begin: usize,
        chunk: &Chunk,
        scratch: &mut ExpressionState,
        live: Option<&Selection>,
    ) -> Result<Selection> {
        if matches!(self.steps[index], Step::Conjunction { .. }) {
            return self.branches(index, begin, chunk, scratch, live, &[]);
        }
        for step in begin..index {
            self.run_step(step, chunk, scratch)?;
        }
        let timing = self.strings[index].then(|| stage::Timing::start(Stage::Strings));
        let kept = self.kept(index, chunk, scratch, live);
        if let Some(timing) = timing {
            timing.stop(0);
        }
        kept
    }

    /// The rows the last step of an operand keeps, once the steps under it have run.
    fn kept(
        &self,
        index: usize,
        chunk: &Chunk,
        scratch: &mut ExpressionState,
        live: Option<&Selection>,
    ) -> Result<Selection> {
        // Straight to the rows it keeps, and only among the ones still in play, where the list and
        // the column allow it. See [`crate::predicate::select_in`].
        if let Step::InSet { input, members } = &self.steps[index] {
            let column = self.operand(*input, chunk, &scratch.slots)?;
            if let Some(kept) = crate::predicate::select_in(column, members, live) {
                return Ok(kept);
            }
        }
        if let Step::Compare { op, left, right, held } = &self.steps[index] {
            let one = self.operand(*left, chunk, &scratch.slots)?;
            let other = self.operand(*right, chunk, &scratch.slots)?;
            let held = held.as_ref();
            return match live {
                // The first operand has every row in play, and asking the threaded kernel for that
                // would be a pass over an identity selection the unthreaded one does not need.
                None => select_prepared(*op, one, other, held),
                Some(live) => refine_prepared(*op, one, other, live, held),
            };
        }
        // A later LIKE in a threaded filter often sees only a handful of survivors.
        // Gather its arguments, not the whole chunk, while preserving the stable
        // dictionary behind a gathered string column. The ordinary full-vector
        // path remains cheaper when most rows are still live.
        if let Some(live) = live
            && live.len().saturating_mul(4) <= chunk.len()
        {
            // Only a trusted builtin tag permits this LIKE optimization; SQL spelling alone
            // must not change the batch contract of an extension with the same name.
            let call = match &self.steps[index] {
                Step::Function { function, start, len, .. } => {
                    Some((function.name(), *start, *len))
                }
                _ => None,
            };
            if let Some((Some("~~" | "!~~" | "~~*" | "!~~*"), start, len)) = call {
                let flags = self
                    .with_operands(start, len, chunk, &scratch.slots, |args| {
                        let gathered = args
                            .iter()
                            .map(|arg| arg.gather(live.indices()))
                            .collect::<Result<Vec<_>>>()?;
                        let narrowed = gathered.iter().collect::<Vec<_>>();
                        match &self.steps[index] {
                            Step::Function { function, written, .. } => function.evaluate(
                                &narrowed,
                                live.len(),
                                &self.types[index],
                                self.time_zone,
                                Some(&|| written.clone()),
                            ),
                            _ => Err(Error::internal("a narrowed LIKE lost its function")),
                        }
                    })
                    .map_err(|error| error.with_fallback_span(self.spans[index]))?;
                return Ok(selection(&flags, live.len()).compose(live));
            }
        }
        self.run_step(index, chunk, scratch)?;
        let flags = self.operand(index, chunk, &scratch.slots)?;
        match live {
            None => Ok(selection(flags, chunk.len())),
            Some(live) => refine_flags(flags, live),
        }
    }

    /// Runs every step in order, filling the slots.
    fn run(&self, chunk: &Chunk, scratch: &mut ExpressionState) -> Result<()> {
        scratch.slots.clear();
        scratch.slots.resize_with(self.steps.len(), || None);
        for index in 0..self.steps.len() {
            self.run_step(index, chunk, scratch)?;
        }
        Ok(())
    }

    /// Runs one step and empties the slot of every operand this was the last step to read.
    fn run_step(&self, index: usize, chunk: &Chunk, scratch: &mut ExpressionState) -> Result<()> {
        let produced = self.compute_step(index, chunk, scratch)?;
        scratch.slots[index] = produced;
        let slots = &mut scratch.slots;
        self.for_each_operand(index, |operand| {
            if self.last_use[operand] == index {
                slots[operand] = None;
            }
        });
        Ok(())
    }

    /// Evaluate without retiring the operands, so literal arguments can be reused.
    #[inline]
    fn compute_step(
        &self,
        index: usize,
        chunk: &Chunk,
        scratch: &ExpressionState,
    ) -> Result<Option<Vector>> {
        let timing = self.strings[index].then(|| stage::Timing::start(Stage::Strings));
        let produced = self.step(index, chunk, &scratch.slots);
        if let Some(timing) = timing {
            timing.stop(0);
        }
        produced.map_err(|error| error.with_fallback_span(self.spans[index]))
    }

    /// Runs one step, given what the steps before it produced.
    fn step(
        &self,
        index: usize,
        chunk: &Chunk,
        slots: &[Option<Vector>],
    ) -> Result<Option<Vector>> {
        let ty = &self.types[index];
        let produced = match &self.steps[index] {
            Step::Column(_) => None,
            Step::Constant(value) => Some(Vector::constant(ty.clone(), value.clone(), chunk.len())),
            Step::Cast { input, try_cast, cast } => Some(cast(
                self.operand(*input, chunk, slots)?,
                ty,
                *try_cast,
                Some(self.time_zone),
            )?),
            Step::Compare { op, left, right, held } => Some(compare_prepared(
                *op,
                self.operand(*left, chunk, slots)?,
                self.operand(*right, chunk, slots)?,
                held.as_ref(),
            )?),
            Step::Conjunction { op, start, len } => {
                Some(
                    self.with_operands(*start, *len, chunk, slots, |children| {
                        combine(*op, children)
                    })?,
                )
            }
            Step::Function { function, written, start, len } => {
                Some(self.with_operands(*start, *len, chunk, slots, |args| {
                    function.evaluate(
                        args,
                        chunk.len(),
                        ty,
                        self.time_zone,
                        Some(&|| written.clone()),
                    )
                })?)
            }
            Step::InSet { input, members } => {
                Some(in_set(self.operand(*input, chunk, slots)?, members, ty)?)
            }
            Step::Case { arms, otherwise, otherwise_reads, blend } => Some(self.case(
                chunk,
                arms,
                otherwise.as_ref().map(|otherwise| (otherwise, otherwise_reads.as_slice())),
                blend.as_ref(),
                ty,
            )?),
            Step::Try { inner } => {
                let mut scratch = inner.scratch();
                Some(attempt(chunk, ty, |rows| inner.evaluate_one(rows, &mut scratch).cloned())?)
            }
            Step::Generated { inner, column } => Some(
                inner
                    .evaluate_one(chunk, &mut inner.scratch())
                    .cloned()
                    .map_err(|error| crate::incorrect_generated(column, error))?,
            ),
            Step::Fused { fused, fallback } => Some(match fused.run(chunk) {
                Some(answer) => answer,
                None => fallback.evaluate_one(chunk, &mut fallback.scratch())?.clone(),
            }),
            Step::Lambda { inputs, runner, body } => {
                let mut operands = Vec::with_capacity(inputs.len());
                for &input in inputs {
                    operands.push(self.operand(input, chunk, slots)?);
                }
                let mut scratch = body.scratch();
                Some(runner.run(&operands, chunk, &mut |inner| {
                    body.evaluate_one(inner, &mut scratch).cloned()
                })?)
            }
        };
        Ok(produced)
    }

    /// The vector a step produced, or the chunk's column if the step is a column reference.
    fn operand<'v>(
        &self,
        index: usize,
        chunk: &'v Chunk,
        slots: &'v [Option<Vector>],
    ) -> Result<&'v Vector> {
        if let Step::Column(position) = self.steps[index] {
            return chunk.column(position);
        }
        slots[index].as_ref().ok_or_else(|| missing(index))
    }

    /// Hands a kernel the references to an operand list, without allocating for the usual widths.
    ///
    /// One, two and three because those are what a bound tree is made of: every scalar function in
    /// the catalog is unary or binary, a comparison is binary, and a conjunction is two or three
    /// often enough to be worth a line. A stack array for those means a chain of eight additions
    /// makes zero allocations for its operand lists over a chunk instead of eight, and eight
    /// allocations a chunk at the rate a pipeline produces chunks is a real number rather than a
    /// tidiness argument. Anything wider falls back to [`gather`](Self::gather), which is a `Vec`
    /// of pointers and still moves no data.
    fn with_operands<'v, T>(
        &self,
        start: usize,
        len: usize,
        chunk: &'v Chunk,
        slots: &'v [Option<Vector>],
        run: impl FnOnce(&[&'v Vector]) -> Result<T>,
    ) -> Result<T> {
        match self.operands[start..start + len] {
            [a] => run(&[self.operand(a, chunk, slots)?]),
            [a, b] => run(&[self.operand(a, chunk, slots)?, self.operand(b, chunk, slots)?]),
            [a, b, c] => run(&[
                self.operand(a, chunk, slots)?,
                self.operand(b, chunk, slots)?,
                self.operand(c, chunk, slots)?,
            ]),
            _ => {
                let gathered = self.gather(start, len, chunk, slots)?;
                run(&gathered)
            }
        }
    }

    /// References to an operand list, for a kernel that takes a slice of them.
    ///
    /// The `Vec` here is the allocation the module documentation names: it holds pointers rather
    /// than vectors, so it is a dozen bytes an operand and no data moves.
    fn gather<'v>(
        &self,
        start: usize,
        len: usize,
        chunk: &'v Chunk,
        slots: &'v [Option<Vector>],
    ) -> Result<Vec<&'v Vector>> {
        let mut gathered = Vec::with_capacity(len);
        for &operand in &self.operands[start..start + len] {
            gathered.push(self.operand(operand, chunk, slots)?);
        }
        Ok(gathered)
    }

    /// A searched `CASE` over the rows no earlier arm claimed.
    ///
    /// The same shape [`evaluate`](crate::evaluate) has, because the thing that makes it that shape
    /// is a correctness rule rather than a performance one: `CASE WHEN x <> 0 THEN 1 / x ELSE 0 END`
    /// divides by zero on the rows the arm excludes if the arm is evaluated for them.
    ///
    /// Each arm answers the rows no earlier arm claimed, so the answers come back short and out of
    /// order and have to be put back in the order the rows arrived in. That is what [`Assembly`] is:
    /// the arms are laid end to end into one run of data and the interleave is a single typed copy
    /// over it. It used to be a `Vec<Value>` filled a row at a time and handed to
    /// `Vector::from_values`, which is a heap allocation and a drop for every string in the answer.
    /// On the ClickBench query that groups by a `CASE` over `Referer` that was about a quarter of
    /// the whole query.
    ///
    /// What is left of #57 here is the narrowing. An arm still narrows the whole chunk rather than
    /// the columns it reads, and the selection threading that replaces the narrowing entirely is
    /// the item this one was carved out of.
    fn case(
        &self,
        chunk: &Chunk,
        arms: &[PreparedArm],
        otherwise: Option<(&ExpressionExecutor, &[usize])>,
        blend: Option<&Blend>,
        ty: &LogicalType,
    ) -> Result<Vector> {
        let claimed = self.claims(chunk, arms)?;
        if let Some(blend) = blend
            && let Some(blended) = blended(chunk, &claimed, blend)?
        {
            return Ok(blended);
        }
        let mut built = Assembly::new(ty.clone(), chunk.len())?;
        let branches = arms
            .iter()
            .map(|arm| (&arm.then, arm.then_reads.as_slice()))
            .map(Some)
            .chain([otherwise]);
        for (branch, rows) in branches.zip(&claimed) {
            let (Some((branch, reads)), false) = (branch, rows.is_empty()) else { continue };
            // A literal is the same value for every row it claimed, so it is placed once for all of
            // them, and there is nothing to cut and nothing to run. The `ELSE 0` of a conditional
            // sum is this, and it used to be a cut of the chunk and a value written a row at a time.
            if let [Step::Constant(value)] = branch.steps.as_slice() {
                let piece = Vector::constant(branch.types[0].clone(), value.clone(), rows.len());
                built.place(&placed(rows)?, &piece)?;
                continue;
            }
            // The same cut the conditions skip above, skipped here for the same reason: a branch
            // that claimed every row claimed them in order, so narrowing to them is a copy of every
            // column in the chunk to arrive back at the chunk.
            let cut;
            let matched = if rows.len() == chunk.len() {
                chunk
            } else {
                cut = narrow_reading(chunk, rows, reads)?;
                &cut
            };
            let mut scratch = branch.scratch();
            let results = branch.evaluate_one(matched, &mut scratch)?;
            built.place(&placed(rows)?, results)?;
        }
        built.finish()
    }

    /// The rows each branch of a `CASE` answers, one list per arm in order and the `ELSE` last.
    ///
    /// Only the conditions are run here, which is what keeps the rule the doc above states: an arm's
    /// condition is evaluated over the rows no earlier arm claimed, so a condition that would raise
    /// on a row an earlier arm took is never asked about it. The results are worked out afterwards,
    /// once, from these lists, and both ways of working them out want the same thing, which is the
    /// rows of one branch in the order they arrived in.
    fn claims(&self, chunk: &Chunk, arms: &[PreparedArm]) -> Result<Vec<Vec<usize>>> {
        let mut claimed = Vec::with_capacity(arms.len() + 1);
        let mut pending: Vec<usize> = (0..chunk.len()).collect();
        for arm in arms {
            if pending.is_empty() {
                claimed.push(Vec::new());
                continue;
            }
            // `pending` starts as every row in order and only ever shrinks, so the same length is
            // the same rows in the same order and there is nothing to cut. That is the whole of the
            // first arm of a one armed `CASE`, which is the shape of the ClickBench query this was
            // measured on, and cutting it was a copy of every column in the chunk for nothing.
            let cut;
            let narrowed = if pending.len() == chunk.len() {
                chunk
            } else {
                cut = narrow_reading(chunk, &pending, &arm.when_reads)?;
                &cut
            };
            let mut scratch = arm.when.scratch();
            let flags = arm.when.evaluate_one(narrowed, &mut scratch)?;
            // The flags are read as the positions they keep, in one sweep of the booleans and their
            // validity, rather than as a value per row. The value per row was a quarter of what the
            // conditions cost on ClickBench 40, whose one arm tests two columns of small integers.
            let kept = selection(flags, pending.len());
            let mut taken = Vec::with_capacity(kept.len());
            let mut still = Vec::with_capacity(pending.len() - kept.len());
            let mut next = 0;
            for at in kept.iter() {
                still.extend_from_slice(&pending[next..at]);
                taken.push(pending[at]);
                next = at + 1;
            }
            still.extend_from_slice(&pending[next..]);
            claimed.push(taken);
            pending = still;
        }
        claimed.push(pending);
        Ok(claimed)
    }

    /// Flattens one expression, appending its steps and returning the index of its last one.
    fn push(
        &mut self,
        plan: &impl crate::ExecutionInput,
        expr: ExprRef,
        schema: &BoundSchema,
    ) -> Result<usize> {
        if self.share
            && let Some(&step) = self.shared.get(&expr)
        {
            return Ok(step);
        }
        let ty = plan.expr_type(expr).clone();
        if self.fuse
            && let Some(fused) = Fused::compile(plan, expr, schema)
        {
            let fallback = Self::built(plan, &[expr], schema, false, false)?;
            let step = Step::Fused { fused: Box::new(fused), fallback: Box::new(fallback) };
            return Ok(self.place(plan, expr, step, ty));
        }
        if let Some((stamp, count)) = stamped_seconds(plan, expr) {
            let (start, len) = self.push_list(plan, &[stamp, count], schema)?;
            let step = Step::Function {
                function: Call::Intrinsic((plan.function_provider().scalar)(
                    "__brew_stamp_seconds",
                    &self.literals(start, len),
                )),
                written: written(plan, expr, schema),
                start,
                len,
            };
            return Ok(self.place(plan, expr, step, ty));
        }
        if let Some((call, one, other)) = widened(plan, expr) {
            let (start, len) = self.push_list(plan, &[one, other], schema)?;
            let step = Step::Function {
                function: Call::Intrinsic((plan.function_provider().scalar)(call, &[])),
                written: written(plan, expr, schema),
                start,
                len,
            };
            return Ok(self.place(plan, expr, step, ty));
        }
        struct StepBuilder<'a, P> {
            prepared: &'a mut ExpressionExecutor,
            plan: &'a P,
            expr: ExprRef,
            schema: &'a BoundSchema,
            ty: &'a LogicalType,
            result: Option<Result<Step>>,
        }
        impl<P: crate::ExecutionInput> BoundExprVisitor for StepBuilder<'_, P> {
            fn visit_input(&mut self, node: &InputExpr) {
                let position = node.index as usize;
                self.result = Some(
                    if position >= self.schema.width()
                        || &self.schema.fields()[position].ty != self.ty
                    {
                        Err(Error::internal("physical input slot does not match its layout"))
                    } else {
                        Ok(Step::Column(position))
                    },
                );
            }
            fn visit_column(&mut self, node: &ColumnExpr) {
                let binding = node.binding;
                self.result = Some(
                    self.schema
                        .position_of(binding)
                        .ok_or_else(|| {
                            Error::internal(format!(
                                "column #{}.{} is not in the schema this operator was given",
                                binding.table, binding.column
                            ))
                        })
                        .map(Step::Column),
                );
            }
            fn visit_constant(&mut self, node: &ConstantExpr) {
                self.result = Some(Ok(Step::Constant(self.plan.value(node.value).clone())));
            }
            fn visit_cast(&mut self, node: &CastExpr) {
                self.result = Some((|| {
                    Ok(Step::Cast {
                        cast: self.plan.function_provider().cast,
                        input: self.prepared.push(self.plan, node.input, self.schema)?,
                        try_cast: node.try_cast,
                    })
                })());
            }
            fn visit_compare(&mut self, node: &CompareExpr) {
                self.result = Some((|| {
                    let left = self.prepared.push(self.plan, node.left, self.schema)?;
                    let right = self.prepared.push(self.plan, node.right, self.schema)?;
                    Ok(Step::Compare {
                        op: node.op,
                        left,
                        right,
                        held: self.prepared.held(left, right),
                    })
                })());
            }
            fn visit_conjunction(&mut self, node: &ConjunctionExpr) {
                self.result = Some((|| {
                    let list = self.plan.expr_list(node.children).to_vec();
                    match self.prepared.membership(self.plan, node.op, &list, self.schema)? {
                        Some(step) => Ok(step),
                        None => {
                            let (start, len) =
                                self.prepared.push_list(self.plan, &list, self.schema)?;
                            Ok(Step::Conjunction { op: node.op, start, len })
                        }
                    }
                })());
            }
            fn visit_function(&mut self, node: &FunctionExpr) {
                let FunctionExpr { name, args } = *node;
                self.result = Some((|| {
                    if let Some((lambda, inputs)) = lambda_call(self.plan, args) {
                        let Some(&LambdaExpr { body, .. }) =
                            self.plan.expr_as::<LambdaExpr>(lambda)
                        else {
                            return Err(Error::internal("a lambda call without a lambda"));
                        };
                        let runner = Lambda::new(
                            self.plan,
                            self.plan.string(name),
                            lambda,
                            &inputs,
                            self.schema,
                        )?;
                        let body = ExpressionExecutor::one(self.plan, body, runner.schema())?;
                        let mut steps = Vec::with_capacity(inputs.len());
                        for &input in &inputs {
                            steps.push(self.prepared.push(self.plan, input, self.schema)?);
                        }
                        return Ok(Step::Lambda {
                            inputs: steps,
                            runner: Box::new(runner),
                            body: Box::new(body),
                        });
                    }
                    if self.plan.string(name) == "try" {
                        let [only] = self.plan.expr_list(args)[..] else {
                            return Err(Error::internal("a TRY without exactly one operand"));
                        };
                        return Ok(Step::Try {
                            inner: Box::new(ExpressionExecutor::one(self.plan, only, self.schema)?),
                        });
                    }
                    if self.plan.string(name) == crate::GENERATED {
                        let [only, column] = self.plan.expr_list(args)[..] else {
                            return Err(Error::internal(
                                "a generated column without its operand and name",
                            ));
                        };
                        let column = self
                            .plan
                            .expr_as::<ConstantExpr>(column)
                            .and_then(|c| self.plan.value(c.value).as_str().map(str::to_owned));
                        let Some(column) = column else {
                            return Err(Error::internal(
                                "a generated column named by an expression",
                            ));
                        };
                        return Ok(Step::Generated {
                            inner: Box::new(ExpressionExecutor::one(self.plan, only, self.schema)?),
                            column,
                        });
                    }
                    let (start, len) = self.prepared.push_list(
                        self.plan,
                        self.plan.expr_list(args),
                        self.schema,
                    )?;
                    let literals = self.prepared.literals(start, len);
                    let function = match self.plan.function(name) {
                        Some(f) => Call::Registered(f.prepared(&literals)?),
                        None => Call::Intrinsic((self.plan.function_provider().scalar)(
                            self.plan.string(name),
                            &literals,
                        )),
                    };
                    Ok(Step::Function {
                        function,
                        written: written(self.plan, self.expr, self.schema),
                        start,
                        len,
                    })
                })());
            }
            fn visit_lambda_param(&mut self, node: &LambdaParamExpr) {
                let binding = node.binding;
                self.result = Some(
                    self.schema
                        .position_of(binding)
                        .ok_or_else(|| {
                            Error::internal(format!(
                                "lambda parameter @{}.{} is not in the schema its body was given",
                                binding.table, binding.column
                            ))
                        })
                        .map(Step::Column),
                );
            }
            fn visit_lambda(&mut self, _node: &LambdaExpr) {
                self.result = Some(Err(Error::internal(
                    "a lambda was evaluated outside the function that takes it",
                )));
            }
            fn visit_aggregate(&mut self, node: &AggregateExpr) {
                self.result = Some(Err(Error::internal(format!(
                    "the {} aggregate was evaluated as an ordinary expression",
                    self.plan.string(node.name)
                ))));
            }
            fn visit_window(&mut self, node: &WindowExpr) {
                self.result = Some(Err(Error::internal(format!(
                    "the {} window function was evaluated as an ordinary expression",
                    self.plan.string(node.name)
                ))));
            }
            fn visit_case(&mut self, node: &CaseExpr) {
                let CaseExpr { arms, otherwise } = *node;
                self.result = Some((|| {
                    let mut prepared = Vec::new();
                    for &arm in self.plan.arm_list(arms) {
                        prepared.push(PreparedArm {
                            when: ExpressionExecutor::one(self.plan, arm.when, self.schema)?,
                            then: ExpressionExecutor::one(self.plan, arm.then, self.schema)?,
                            when_reads: reads(self.plan, arm.when, self.schema),
                            then_reads: reads(self.plan, arm.then, self.schema),
                        });
                    }
                    let otherwise_reads = otherwise
                        .map(|otherwise| reads(self.plan, otherwise, self.schema))
                        .unwrap_or_default();
                    let otherwise = match otherwise {
                        Some(otherwise) => {
                            Some(ExpressionExecutor::one(self.plan, otherwise, self.schema)?)
                        }
                        None => None,
                    };
                    let blend = blending(self.ty, &prepared, otherwise.as_ref());
                    Ok(Step::Case { arms: prepared, otherwise, otherwise_reads, blend })
                })());
            }
            fn visit_extension(&mut self, node: &dyn Expression) {
                self.result = Some(Err(Error::not_implemented(format!(
                    "expression extension `{}` has no built-in physical evaluator",
                    node.kind_name()
                ))));
            }
        }
        let mut visitor = StepBuilder { prepared: self, plan, expr, schema, ty: &ty, result: None };
        plan.expression(expr).accept(&mut visitor);
        let step = visitor.result.expect("visitor produced a prepared step")?;
        Ok(self.place(plan, expr, step, ty))
    }

    /// Appends a built step and answers its index.
    fn place(
        &mut self,
        plan: &impl crate::ExecutionInput,
        expr: ExprRef,
        step: Step,
        ty: LogicalType,
    ) -> usize {
        self.steps.push(step);
        self.types.push(ty);
        self.spans.push(plan.expr_span(expr));
        let step = self.steps.len() - 1;
        if self.share {
            self.shared.insert(expr, step);
        }
        step
    }

    /// Flattens a list of expressions and records where its operand run starts and how long it is.
    ///
    /// The operand run is written after every child has been flattened rather than as they go,
    /// because a child that is itself a list would otherwise interleave its run with this one.
    fn push_list(
        &mut self,
        plan: &impl crate::ExecutionInput,
        exprs: &[ExprRef],
        schema: &BoundSchema,
    ) -> Result<(usize, usize)> {
        let mut indices = Vec::with_capacity(exprs.len());
        for &expr in exprs {
            indices.push(self.push(plan, expr, schema)?);
        }
        let start = self.operands.len();
        let len = indices.len();
        self.operands.extend(indices);
        Ok((start, len))
    }

    /// This connective folded back into the `IN` the user wrote, or `None` when it is not one.
    ///
    /// What the binder writes for `x IN (1, 2, 3)` is `x = 1 OR x = 2 OR x = 3`, and for
    /// `x NOT IN (1, 2, 3)` it is `x <> 1 AND x <> 2 AND x <> 3`. So the shape looked for is every
    /// child a comparison of the one direction, every left the same expression, and every right a
    /// literal. Anything else is left alone, which covers the `OR` that was written as an `OR` and
    /// the one where an `IN` has been flattened together with another branch. The second is a fold
    /// this could make and does not, and it is worth having later out of a query that wants it
    /// rather than now out of a guess.
    ///
    /// This runs before the children are pushed, and that is the whole reason it is here rather than
    /// as a pass over the finished array. A step that nothing reads is still a step the walk runs,
    /// because the walk over a subtree is a range and not a graph, so folding after the fact would
    /// leave every equality in place and running.
    fn membership(
        &mut self,
        plan: &impl crate::ExecutionInput,
        op: Connective,
        children: &[ExprRef],
        schema: &BoundSchema,
    ) -> Result<Option<Step>> {
        let wanted = match op {
            Connective::Or => CompareOp::Equal,
            Connective::And => CompareOp::NotEqual,
        };
        let mut subject: Option<ExprRef> = None;
        let mut values = Vec::with_capacity(children.len());
        for &child in children {
            let Some(&CompareExpr { op: found, left, right }) = plan.expr_as::<CompareExpr>(child)
            else {
                return Ok(None);
            };
            if found != wanted || !same(plan, *subject.get_or_insert(left), left) {
                return Ok(None);
            }
            let Some(constant) = plan.expr_as::<ConstantExpr>(right) else {
                return Ok(None);
            };
            values.push(plan.value(constant.value).clone());
        }
        let (Some(subject), Some(mut members)) =
            (subject, Members::of(&values, op == Connective::And))
        else {
            return Ok(None);
        };
        // A list over the first characters of a text column is asked of the column as it is, so no
        // substring is made. See [`Members::prefixed`].
        let subject = match leading(plan, subject) {
            Some((text, length)) if members.prefixed(length) => text,
            _ => subject,
        };
        Ok(Some(Step::InSet { input: self.push(plan, subject, schema)?, members }))
    }

    /// The literal side of a comparison, in the one row column the comparison reads it through.
    ///
    /// The right side first, because that is the side the binder puts a literal on and the side the
    /// loops are written for. Two literals is a comparison the optimizer folded, and if it did not
    /// then the kernel answers it once for the whole vector and never reads either column, so
    /// neither side is built here.
    fn held(&self, left: usize, right: usize) -> Option<Held> {
        let (at, other) = match (&self.steps[left], &self.steps[right]) {
            (Step::Constant(_), Step::Constant(_)) => return None,
            (_, Step::Constant(value)) => (right, value),
            (Step::Constant(value), _) => (left, value),
            _ => return None,
        };
        Held::of(&self.types[at], other)
    }

    /// The literal behind each argument in a run of the operand list, and `None` for an argument
    /// that is anything else.
    ///
    /// This is what a literal preparation hoists from. An argument that is a literal in the plan arrives as a
    /// constant vector holding exactly this value on every chunk, so what a kernel reads here is
    /// what it would have read per chunk. An argument that is a cast of a literal reads as `None`,
    /// which is a call the kernel decides per chunk as it always did, and the optimizer folds most
    /// of those before the plan gets here anyway.
    fn literals(&self, start: usize, len: usize) -> Vec<Option<Value>> {
        self.operands[start..start + len]
            .iter()
            .map(|&operand| match &self.steps[operand] {
                Step::Constant(value) => Some(value.clone()),
                _ => None,
            })
            .collect()
    }
}

/// Whether two expressions of one plan are the same expression, written once or written twice.
///
/// The binder binds the subject of an `IN` once and points every comparison it writes at that one
/// reference, so the answer is almost always the first line. A plan that has been through a rewrite,
/// and a plan read back from its own text, hold two copies of the same tree instead, and for the
/// fold in [`ExpressionExecutor::membership`] those are the same expression.
///
/// The four shapes handled are what an `IN` is written over: a column, a literal, a cast of either,
/// and a call, which is TPC-H query 22 asking whether the first two digits of a phone number are in
/// a list. Anything else answers no, which costs a fold that could have happened rather than a wrong
/// one. The walk is bounded by the size of the subject and a subject is small.
/// The timestamp and the whole count of `stamp + to_seconds(CAST(count AS DOUBLE))`, the shape the
/// benchmark view writes `INTERVAL (EventTime) SECOND` in, and `None` for anything else.
///
/// It runs as one call, the function library's `__brew_stamp_seconds`, rather than as a cast to a
/// double, an interval per row and a shift by it.
fn stamped_seconds(plan: &impl crate::ExecutionInput, expr: ExprRef) -> Option<(ExprRef, ExprRef)> {
    let &FunctionExpr { name, args } = plan.expr_as::<FunctionExpr>(expr)?;
    if plan.string(name) != "+" || plan.expr_type(expr) != &LogicalType::Timestamp {
        return None;
    }
    let &[one, other] = plan.expr_list(args) else { return None };
    let (stamp, interval) =
        if plan.expr_type(one) == &LogicalType::Timestamp { (one, other) } else { (other, one) };
    if plan.expr_type(stamp) != &LogicalType::Timestamp {
        return None;
    }
    let &FunctionExpr { name, args } = plan.expr_as::<FunctionExpr>(interval)?;
    let &[cast] = plan.expr_list(args) else { return None };
    let Some(&CastExpr { input, try_cast: false }) = plan.expr_as::<CastExpr>(cast) else {
        return None;
    };
    let whole = matches!(
        plan.expr_type(input),
        LogicalType::TinyInt
            | LogicalType::SmallInt
            | LogicalType::Integer
            | LogicalType::BigInt
            | LogicalType::UTinyInt
            | LogicalType::USmallInt
            | LogicalType::UInteger
    );
    (plan.string(name) == "to_seconds" && plan.expr_type(cast) == &LogicalType::Double && whole)
        .then_some((stamp, input))
}

/// The call and the two sides of a decimal `+` or `-` the binder widened past 18 digits, taken
/// from under the widening, and `None` for anything else.
///
/// Two `DECIMAL(18, 4)` added or subtracted are a `DECIMAL(19, 4)`, which is stored in 128 bits, so
/// the binder casts both sides to it first. That is two passes making a vector of `i128` each and a
/// third subtracting them, where the sides were 64 bit numbers whose sum or difference is under
/// twice 10^18 and so cannot overflow either the 64 bits it is computed in or the 19 digits it is
/// stored as. TPC-H q09's `amount` is this, at 319 thousand rows a run, and the two casts were
/// about 27 million of its 366 million instructions. It runs as one call, the function library's
/// `__brew_widened_add` or `__brew_widened_subtract`, which reads the 64 bit sides and writes the
/// answer once.
fn widened(
    plan: &impl crate::ExecutionInput,
    expr: ExprRef,
) -> Option<(&'static str, ExprRef, ExprRef)> {
    let &FunctionExpr { name, args } = plan.expr_as::<FunctionExpr>(expr)?;
    let call = match plan.string(name) {
        "+" => "__brew_widened_add",
        "-" => "__brew_widened_subtract",
        _ => return None,
    };
    let answer = plan.expr_type(expr);
    let LogicalType::Decimal { width, scale } = *answer else { return None };
    if width <= 18 {
        return None;
    }
    let &[one, other] = plan.expr_list(args) else { return None };
    let narrow = |side: ExprRef| {
        let Some(&CastExpr { input, try_cast: false }) = plan.expr_as::<CastExpr>(side) else {
            return None;
        };
        let held = matches!(
            *plan.expr_type(input),
            LogicalType::Decimal { width: under, scale: at } if under <= 18 && at == scale
        );
        (held && plan.expr_type(side) == answer).then_some(input)
    };
    Some((call, narrow(one)?, narrow(other)?))
}

/// The text and the character count of `substring(text, 1, count)`, when that is what `expr` is.
fn leading(plan: &impl crate::ExecutionInput, expr: ExprRef) -> Option<(ExprRef, usize)> {
    let &FunctionExpr { name, args } = plan.expr_as::<FunctionExpr>(expr)?;
    let &[text, start, count] = plan.expr_list(args) else { return None };
    if !matches!(plan.string(name), "substring" | "substr")
        || plan.expr_type(text) != &LogicalType::Varchar
    {
        return None;
    }
    let whole = |at: ExprRef| {
        plan.expr_as::<ConstantExpr>(at).and_then(|constant| match plan.value(constant.value) {
            Value::BigInt(held) => Some(*held),
            Value::Integer(held) => Some(i64::from(*held)),
            _ => None,
        })
    };
    if whole(start)? != 1 {
        return None;
    }
    Some((text, usize::try_from(whole(count)?).ok()?))
}

fn same(plan: &impl crate::ExecutionInput, left: ExprRef, right: ExprRef) -> bool {
    if left == right {
        return true;
    }
    if plan.expr_type(left) != plan.expr_type(right) {
        return false;
    }
    struct Same<'a, P> {
        plan: &'a P,
        right: ExprRef,
        matched: bool,
    }
    impl<P: crate::ExecutionInput> BoundExprVisitor for Same<'_, P> {
        fn visit_column(&mut self, one: &ColumnExpr) {
            self.matched = self.plan.expr_as::<ColumnExpr>(self.right) == Some(one);
        }
        fn visit_input(&mut self, one: &InputExpr) {
            self.matched = self.plan.expr_as::<InputExpr>(self.right) == Some(one);
        }
        fn visit_constant(&mut self, one: &ConstantExpr) {
            self.matched = self.plan.expr_as::<ConstantExpr>(self.right).is_some_and(|other| {
                self.plan.value(one.value).identical(self.plan.value(other.value))
            });
        }
        fn visit_cast(&mut self, one: &CastExpr) {
            self.matched = self.plan.expr_as::<CastExpr>(self.right).is_some_and(|other| {
                one.try_cast == other.try_cast && same(self.plan, one.input, other.input)
            });
        }
        fn visit_function(&mut self, one: &FunctionExpr) {
            self.matched = self.plan.expr_as::<FunctionExpr>(self.right).is_some_and(|other| {
                let (first, second) =
                    (self.plan.expr_list(one.args), self.plan.expr_list(other.args));
                self.plan.string(one.name) == self.plan.string(other.name)
                    && first.len() == second.len()
                    && first.iter().zip(second).all(|(&a, &b)| same(self.plan, a, b))
            });
        }
        fn visit_compare(&mut self, _node: &CompareExpr) {}
        fn visit_conjunction(&mut self, _node: &ConjunctionExpr) {}
        fn visit_aggregate(&mut self, _node: &AggregateExpr) {}
        fn visit_window(&mut self, _node: &WindowExpr) {}
        fn visit_case(&mut self, _node: &CaseExpr) {}
        fn visit_lambda(&mut self, _node: &LambdaExpr) {}
        fn visit_lambda_param(&mut self, _node: &LambdaParamExpr) {}
        fn visit_extension(&mut self, _node: &dyn Expression) {}
    }
    let mut visitor = Same { plan, right, matched: false };
    plan.expression(left).accept(&mut visitor);
    visitor.matched
}

/// What touching a value of this type costs, against a fixed width one as the unit.
///
/// A variable length value is a pointer to follow and a length that is not the same twice, and a
/// nested one is that per element. Four is not measured, and what it has to be is large enough that
/// the ordering puts a fixed width comparison in front of a string one and small enough that it does
/// not put one in front of a string comparison that rejects every row.
fn touching(ty: &LogicalType) -> f64 {
    match ty.physical() {
        PhysicalType::Varlen => 4.0,
        PhysicalType::List | PhysicalType::Array | PhysicalType::Struct => 8.0,
        _ => 1.0,
    }
}

/// The error for a slot that should have held something and did not.
///
/// This cannot happen while the array is in post order, since every operand's index is smaller than
/// the index of the step using it and every step runs in order. It is an error rather than a panic
/// because the property it depends on is a property of [`ExpressionExecutor::push`], and the day somebody
/// writes a pass that reorders the array is the day it stops holding.
fn missing(index: usize) -> Error {
    Error::internal(format!("step {index} was used as an operand before it produced anything"))
}

/// Chunk rows as the positions an [`Assembly`] places a piece at.
///
/// A chunk is at most [`VECTOR_SIZE`](brew_vector::VECTOR_SIZE) rows, so the conversion cannot fail
/// in practice. It is checked rather than cast because a silent truncation here would put a value in
/// the wrong row, and a wrong row is the one kind of bug nothing downstream can notice.
fn placed(rows: &[usize]) -> Result<Vec<u32>> {
    rows.iter()
        .map(|&row| {
            u32::try_from(row).map_err(|_| Error::internal("a chunk of more than u32 rows"))
        })
        .collect()
}

/// A `CASE` answered as codes over the dictionary its branches share, or `None` for a chunk that
/// cannot be.
///
/// Declined per chunk rather than once, because whether a column arrives coded is a fact about the
/// chunk and not about the expression. The same query reads codes out of a Cask file and plain
/// strings out of rows held in memory, and one file can hand a column over as a dictionary in one
/// part and as plain data in the next. Everything that declines does so before a code is written, so
/// the caller starts the general path from nothing rather than from a half filled answer.
fn blended(chunk: &Chunk, claimed: &[Vec<usize>], blend: &Blend) -> Result<Option<Vector>> {
    let Some((dictionary, literals)) = agreed(chunk, blend)? else { return Ok(None) };
    let mut codes = vec![0; chunk.len()];
    for (branch, rows) in blend.branches.iter().zip(claimed) {
        match *branch {
            Branch::Column(position) => {
                let Some((from, _)) = chunk.column(position)?.stable_dictionary_parts() else {
                    return Ok(None);
                };
                for &row in rows {
                    codes[row] = from[row];
                }
            }
            Branch::Literal(at) => {
                for &row in rows {
                    codes[row] = literals[at];
                }
            }
        }
    }
    Vector::stable_dictionary(codes, dictionary).map(Some)
}

/// The one dictionary every branch of a blend names values in, and the code each literal sits at.
///
/// Three things say no. A column that did not arrive as a stable dictionary has no codes to copy. A
/// second column over a different dictionary would have codes that mean something else, and a code
/// is a position in one dictionary and nothing anywhere else. And a literal the dictionary does not
/// hold has no code at all, which for `ELSE ''` over a column where no row is empty is the honest
/// answer rather than a missing one.
///
/// The null check is the fourth. A dictionary keeps its nulls in the values it points at rather than
/// beside its codes, so a column carrying its own validity is one whose codes do not say everything
/// the column says, and copying them would turn its nulls into whatever their codes happen to name.
fn agreed(chunk: &Chunk, blend: &Blend) -> Result<Option<(Arc<Vector>, Vec<u32>)>> {
    let mut held: Option<(&Vector, &Arc<Vector>)> = None;
    for branch in &blend.branches {
        let Branch::Column(position) = *branch else { continue };
        let column = chunk.column(position)?;
        let Some((_, dictionary)) = column.stable_dictionary_parts() else { return Ok(None) };
        if column.validity().has_nulls(chunk.len()) {
            return Ok(None);
        }
        match held {
            Some((_, first)) if !Arc::ptr_eq(first, dictionary) => return Ok(None),
            Some(_) => {}
            None => held = Some((column, dictionary)),
        }
    }
    let Some((column, dictionary)) = held else { return Ok(None) };
    let mut codes = Vec::with_capacity(blend.literals.len());
    for (text, lookup) in &blend.literals {
        match lookup.find(column, text.as_bytes()) {
            Some(Ok(Found::At(code))) => codes.push(code),
            Some(Err(error)) => return Err(error),
            Some(Ok(Found::Absent)) | None => return Ok(None),
        }
    }
    Ok(Some((Arc::clone(dictionary), codes)))
}

/// The blend a `CASE` can be answered by, or `None` for one that has to read its branches' values.
fn blending(
    ty: &LogicalType,
    arms: &[PreparedArm],
    otherwise: Option<&ExpressionExecutor>,
) -> Option<Blend> {
    if !matches!(ty, LogicalType::Varchar) {
        return None;
    }
    let otherwise = otherwise?;
    let mut branches = Vec::with_capacity(arms.len() + 1);
    let mut literals = Vec::new();
    for branch in arms.iter().map(|arm| &arm.then).chain([otherwise]) {
        branches.push(named(branch, &mut literals)?);
    }
    // All of them literals means there is no dictionary to name any of them in, and a `CASE` whose
    // every branch is a constant is not a thing anybody writes.
    let any = branches.iter().any(|branch| matches!(branch, Branch::Column(_)));
    any.then_some(Blend { branches, literals })
}

/// The branch a prepared expression stands for, when it names a value rather than computing one.
fn named(prepared: &ExpressionExecutor, literals: &mut Vec<(String, Lookup)>) -> Option<Branch> {
    match prepared.steps.as_slice() {
        [Step::Column(position)] => Some(Branch::Column(*position)),
        [Step::Constant(Value::Varchar(text))] => {
            literals.push((text.clone(), Lookup::default()));
            Some(Branch::Literal(literals.len() - 1))
        }
        _ => None,
    }
}

/// The chunk cut down to the given rows.
///
/// The reason `CASE` is written with this rather than by evaluating every arm over the whole chunk
/// and picking afterwards. `CASE WHEN x <> 0 THEN 1 // x ELSE 0 END` divides by zero on the rows the
/// arm does not apply to if the arm is evaluated for them, and a `CASE` that raises on a row it was
/// written to exclude is the classic wrong answer this shape prevents.
/// `TRY(x)` over a chunk, where `run` evaluates `x` over whatever chunk it is given.
///
/// The whole chunk first, and only if that raises one of the errors `TRY` catches is it run again a
/// row at a time with a null for each row that raises, which is the pin's order. A chunk that
/// raises nothing pays for nothing, and any other error goes out as it came in.
pub(crate) fn attempt(
    chunk: &Chunk,
    ty: &LogicalType,
    mut run: impl FnMut(&Chunk) -> Result<Vector>,
) -> Result<Vector> {
    match run(chunk) {
        Err(error) if caught(&error) => {}
        answer => return answer,
    }
    let mut values = Vec::with_capacity(chunk.len());
    // row at a time: this is the path for a chunk in which some row raised, and finding which one
    // is the whole of what it does.
    for row in 0..chunk.len() {
        values.push(match run(&narrow(chunk, &[row])?) {
            Ok(one) => one.try_value_at(0)?,
            Err(error) if caught(&error) => Value::Null,
            Err(error) => return Err(error),
        });
    }
    Vector::from_values(ty.clone(), &values)
}

/// Whether `TRY` answers null for this error rather than passing it on, which is the pin's three
/// kinds of error a value can cause. The binder's folding has the same list.
fn caught(error: &Error) -> bool {
    matches!(error.code(), ErrorCode::Conversion | ErrorCode::OutOfRange | ErrorCode::InvalidInput)
}

pub(crate) fn narrow(chunk: &Chunk, rows: &[usize]) -> Result<Chunk> {
    let mut selection = Selection::with_capacity(rows.len());
    for &row in rows {
        selection.push(row);
    }
    chunk.clone().select(&selection)
}

/// [`narrow`] for an expression that reads only the columns `reads` names, in order.
///
/// Those are cut down to the rows and every other column is a null of its type, which costs nothing
/// to make and is never read. The columns keep their places, so the expression prepared against the
/// whole chunk finds what it reads where it expects it.
fn narrow_reading(chunk: &Chunk, rows: &[usize], reads: &[usize]) -> Result<Chunk> {
    if reads.len() == chunk.width() {
        return narrow(chunk, rows);
    }
    let mut selection = Selection::with_capacity(rows.len());
    for &row in rows {
        selection.push(row);
    }
    let read = reads.iter().map(|&at| chunk.column(at).cloned()).collect::<Result<Vec<_>>>()?;
    let mut cut =
        Chunk::with_rows(read, chunk.len())?.select(&selection)?.into_columns().into_iter();
    let mut columns = Vec::with_capacity(chunk.width());
    for (at, column) in chunk.columns().iter().enumerate() {
        columns.push(if reads.binary_search(&at).is_ok() {
            cut.next().ok_or_else(|| Error::internal("a cut of a case branch lost a column"))?
        } else {
            Vector::constant(column.logical_type().clone(), Value::Null, rows.len())
        });
    }
    Chunk::with_rows(columns, rows.len())
}

/// The columns of `schema` that `expr` reads, in order and each once.
fn reads(plan: &impl crate::ExecutionInput, expr: ExprRef, schema: &BoundSchema) -> Vec<usize> {
    let mut reads = Vec::new();
    plan.read_columns(expr, &mut |_, binding| reads.extend(schema.position_of(binding)));
    // Inside a lambda's body the parameters are columns of the chunk too, and a cut that left
    // them out would give an arm after the first a null where each element should be.
    plan.read_parameters(expr, &mut |binding| reads.extend(schema.position_of(binding)));
    fn slots(plan: &impl crate::ExecutionInput, expr: ExprRef, reads: &mut Vec<usize>) {
        if let Some(input) = plan.expr_as::<InputExpr>(expr) {
            reads.push(input.index as usize);
        }
        plan.for_each_operand(expr, &mut |child| slots(plan, child, reads));
    }
    slots(plan, expr, &mut reads);
    reads.sort_unstable();
    reads.dedup();
    reads
}

/// Successful projection whose columns can be transferred exactly once.
#[derive(Debug)]
pub struct Projection<'a, 'b> {
    program: &'a ExpressionExecutor,
    chunk: &'b mut Chunk,
    scratch: &'a mut ExpressionState,
}
impl Projection<'_, '_> {
    pub fn finish(self, output: &mut Vec<Vector>) -> Result<()> {
        let taken = std::mem::replace(self.chunk, Chunk::with_rows(Vec::new(), 0)?);
        self.program.hand_over(taken, self.scratch, output)
    }
}

#[cfg(feature = "test-inspect")]
mod inspect {
    use super::*;
    impl ExpressionState {
        /// The order a connective's operands are run in.
        ///
        /// For the tests that say the learning reached the walk. Nothing in the engine asks a scratch
        /// this, because the walk is the only thing that reads an ordering and it reads its own.
        pub fn order(&self, step: usize) -> Option<&[usize]> {
            self.orders[step].as_ref().map(Ordering::order)
        }
    }

    impl ExpressionExecutor {
        /// How many comparisons have their literal side already built.
        ///
        /// For the tests, for the same reason as [`Self::sets`]: an answer that moved would be a bug,
        /// so the only thing a test can look at is whether the building happened.
        pub fn literals_built(&self) -> usize {
            self.steps
                .iter()
                .filter(|step| matches!(step, Step::Compare { held: Some(_), .. }))
                .count()
        }

        /// How many of the steps are an `IN` list folded back up.
        ///
        /// For the tests, which cannot see the fold in an answer because an answer that changed would
        /// be a bug.
        pub fn sets(&self) -> usize {
            self.steps.iter().filter(|step| matches!(step, Step::InSet { .. })).count()
        }

        /// How many of the steps are a tree of decimal arithmetic run as one loop.
        pub fn fused(&self) -> usize {
            self.steps.iter().filter(|step| matches!(step, Step::Fused { .. })).count()
        }

        /// How many of the function steps worked something out when this was built.
        ///
        /// For the tests, which cannot see the hoisting in an answer because an answer that changed
        /// would be a bug.
        pub fn hoisted(&self) -> usize {
            self.steps
            .iter()
            .filter(|step| matches!(step, Step::Function { function: Call::Intrinsic(f), .. } if f.hoisted))
            .count()
        }
    }

    impl ExpressionExecutor {
        pub fn without_fusion(
            plan: &impl crate::ExecutionInput,
            roots: &[ExprRef],
            schema: &BoundSchema,
        ) -> Result<Self> {
            Self::built(plan, roots, schema, false, false)
        }
        pub fn root_step(&self) -> usize {
            self.roots[0]
        }
        pub fn step_count(&self) -> usize {
            self.steps.len()
        }
        pub fn uses_stamp_seconds(&self) -> bool {
            self.steps.iter().any(
            |step| matches!(step, Step::Function { function, .. } if function.name() == Some("__brew_stamp_seconds"))
        )
        }
    }
    impl ExpressionState {
        pub fn live_slots(&self) -> usize {
            self.slots.iter().filter(|slot| slot.is_some()).count()
        }
    }
}

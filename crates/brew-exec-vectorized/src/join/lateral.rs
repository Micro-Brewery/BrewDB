//! A table function called once per row of its input, which is what `LATERAL` means.
//!
//! `FROM t, range(t.n)` is this operator. Every other correlated shape is answered set at a time,
//! by pushing a relation of the distinct outer values down through the correlated side until the
//! correlation stops, and a table function is where that push has nowhere left to go: its arguments
//! are what produce its rows rather than something read over rows that already exist, so there is
//! nothing underneath it for the relation to be crossed into. This is the operator the unnesting
//! rules hand that relation to.
//!
//! It is still not a loop over the outer rows. What arrives here is the distinct values the
//! correlated columns take, so a query whose outer side has a million rows over five hundred
//! distinct keys makes five hundred calls and not a million. That is the same bargain every other
//! rule in the unnesting pass strikes.
//!
//! Only the series family arrives here, since `unnest` and the two document walks have operators of
//! their own. A reader takes a file name, the binder settles the columns by opening the file, and
//! it refuses a name that is not a constant, so `read_csv` of a correlated column never reaches a
//! plan at all.

use brew_common::{Cancel, Error, LogicalType, Result, Session, SessionTimeZone};
use brew_functions::TableFunction;
use brew_functions::kernels::Stepping;
use brew_logical_planner::{ExprRef, Plan, Slice};
use brew_pipeline::Progress;
use brew_pipeline::Stream;
use brew_vector::{Chunk, Data, Selection, VECTOR_SIZE, Vector};

use crate::schema::Schema;
use brew_functions::table_functions::series_steps;
use brew_physical_planner::{Prepared, Scratch};

/// One call of a series function per input row, with the input row beside every value it produced.
#[derive(Debug)]
pub(crate) struct LateralSeries {
    function: TableFunction,
    /// The arguments, read against a row of the input.
    args: Prepared,
    /// The input's columns followed by the one column a series produces.
    schema: Schema,
    /// The type of the column the series produces, BIGINT or a moment.
    produced: LogicalType,
    /// The zone a series of `TIMESTAMPTZ` steps its days and months in.
    time_zone: SessionTimeZone,
    /// Whether a last column numbers the values of each call from 1, which is `WITH ORDINALITY`.
    ordinality: bool,
    cancel: Cancel,
}

/// Where one instance of the operator is in the input chunk it was given.
#[derive(Debug)]
pub(crate) struct Calling {
    scratch: Scratch,
    /// The input chunk being walked, held while there is any of it left to answer.
    input: Option<Chunk>,
    /// The call each input row resolved to, or nothing where an argument was NULL.
    ///
    /// Worked out for the whole chunk in one pass rather than per row, because the arguments are
    /// ordinary expressions over the input and the evaluator reads a chunk at a time.
    calls: Vec<Option<Stepping>>,
    row: usize,
    /// How many of the current row's values have already come out.
    ///
    /// One call can produce more rows than fit in a chunk, and `range(1000000)` on one input row is
    /// exactly that, so a row is not always finished by the call that started it.
    made: usize,
}

impl LateralSeries {
    /// Applies the session semantics to the arguments' prepared casts.
    #[must_use]
    pub(crate) fn in_session(mut self, session: &Session) -> Self {
        self.args = self.args.in_session(session);
        self.time_zone = session.session_time_zone();
        self
    }

    /// # Errors
    ///
    /// If the name is not a table function, if it is one this operator does not answer, or if an
    /// argument does not resolve against the input's schema. All three are failures of the plan and
    /// are found when the operator is built rather than on the first chunk.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        plan: &Plan,
        input: &Schema,
        index: u32,
        function: TableFunction,
        args: Slice,
        columns: Slice,
        ordinality: bool,
        cancel: &Cancel,
    ) -> Result<Self> {
        if !matches!(function, TableFunction::Range | TableFunction::GenerateSeries) {
            return Err(Error::internal(format!(
                "{}() reading a LATERAL column, which only a series does",
                function.name()
            )));
        }
        // The plan's own field rather than one made up here, so the name is the one the binder gave
        // and a query that renamed the column still finds it. The type is checked rather than taken,
        // because what comes out of this is a BIGINT or a moment and a field that said otherwise
        // would be a chunk that does not match the schema above it.
        let fields = plan.field_list(columns).to_vec();
        let wanted = 1 + usize::from(ordinality);
        let (Some(field), true) = (fields.first(), fields.len() == wanted) else {
            return Err(Error::internal(format!(
                "{}() with {} columns rather than {wanted}",
                function.name(),
                fields.len()
            )));
        };
        let made = field.ty.clone();
        if !matches!(made, LogicalType::BigInt | LogicalType::Timestamp | LogicalType::TimestampTz)
        {
            return Err(Error::internal(format!(
                "{}() producing {} rather than BIGINT or a moment",
                function.name(),
                field.ty
            )));
        }
        let produced = Schema::numbered(fields.clone(), index);
        let schema = Schema::concat(input, &produced);
        let exprs: Vec<ExprRef> = plan.expr_list(args).to_vec();
        Ok(Self {
            function,
            args: Prepared::new(plan, &exprs, input)?,
            produced: made,
            schema,
            time_zone: SessionTimeZone::default(),
            ordinality,
            cancel: cancel.clone(),
        })
    }

    /// What this produces, which is the input's columns and then the function's.
    pub(crate) fn schema(&self) -> &Schema {
        &self.schema
    }

    /// The call each row of `chunk` asks for, or nothing where it asks for no rows at all.
    ///
    /// A NULL in any argument gives no rows, which is what the uncorrelated form answers and is not
    /// the same as an error. A step of zero is an error, and it is raised from here rather than
    /// skipped, because a query that wrote one is asking for a sequence that does not exist.
    fn calls(&self, chunk: &Chunk, scratch: &mut Scratch) -> Result<Vec<Option<Stepping>>> {
        let mut evaluated = Vec::new();
        self.args.evaluate(chunk, scratch, &mut evaluated)?;
        (0..chunk.len())
            .map(|row| {
                let args = evaluated.iter().map(|vector| vector.value_at(row));
                series_steps(self.function, args, self.time_zone)
            })
            .collect()
    }
}

impl Stream for LateralSeries {
    type Local = Calling;

    fn local(&self) -> Calling {
        Calling { scratch: self.args.scratch(), input: None, calls: Vec::new(), row: 0, made: 0 }
    }

    fn push(&self, chunk: &mut Chunk, local: &mut Calling) -> Result<Progress> {
        let input = match local.input.take() {
            // Being asked again, so the chunk holds what went downstream last time and the input
            // rows are the ones this instance kept.
            Some(input) => input,
            None => {
                local.calls = self.calls(chunk, &mut local.scratch)?;
                local.row = 0;
                local.made = 0;
                chunk.clone()
            }
        };
        // Repeat the input row positions, then gather each input column once per batch.
        let mut parents = Selection::with_capacity(VECTOR_SIZE);
        let mut values = Vec::with_capacity(VECTOR_SIZE);
        let mut ordinals = self.ordinality.then(|| Vec::with_capacity(VECTOR_SIZE));
        while local.row < input.len() && values.len() < VECTOR_SIZE {
            // Once per input row, which is the granularity a join checks at and is the only place
            // in this operator that runs long. `range(1000000000)` on one row is one check and then
            // a million chunks, so the re-entry below is what the token actually sees.
            self.cancel.check()?;
            if let Some(call) = &local.calls[local.row] {
                let count = (VECTOR_SIZE - values.len()).min(call.len() - local.made);
                let end = local.made + count;
                call.append_range(local.made..end, &mut values);
                for _ in 0..count {
                    parents.push(local.row);
                }
                if let Some(numbers) = &mut ordinals {
                    // Series lengths are bounded by MAX_SERIES (u32::MAX).
                    numbers.extend((local.made..end).map(|at| at as i64 + 1));
                }
                if end < call.len() {
                    // A call with more values than fit in a chunk. The row stays where it is and the
                    // next call picks up from the value this one stopped at.
                    local.made = end;
                    break;
                }
                local.made = 0;
            }
            local.row += 1;
        }
        let mut columns = Vec::with_capacity(input.width() + 1 + usize::from(self.ordinality));
        for column in input.columns() {
            columns.push(column.gather(parents.indices())?);
        }
        columns.push(Vector::flat(self.produced.clone(), Data::Int64(values.into()))?);
        if let Some(numbers) = ordinals {
            columns.push(Vector::flat(LogicalType::BigInt, Data::Int64(numbers.into()))?);
        }
        *chunk = Chunk::new(columns)?;
        if local.row < input.len() {
            local.input = Some(input);
            return Ok(Progress::Again);
        }
        Ok(Progress::More)
    }
}

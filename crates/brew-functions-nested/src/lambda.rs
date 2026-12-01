//! Collection semantics of transform/filter/reduce/invoke over a prepared batch body.
use brew_common::{Error, LogicalType, Result, Value};
use brew_expr::function::LambdaFunction;
use brew_functions_common::{cast, is_true};
use brew_vector::{Buffer, Chunk, Data, VECTOR_SIZE, Validity, Vector};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The answers are the new elements.
    Transform,
    /// The answers say which elements stay.
    Filter,
    /// The answer is the next step's accumulator, and the last one is the result.
    Reduce,
    /// The answers are the answer, a row each.
    Invoke,
}
impl Kind {
    pub fn of(name: &str) -> Option<Self> {
        Some(match name {
            "list_transform" => Self::Transform,
            "list_filter" => Self::Filter,
            "list_reduce" => Self::Reduce,
            "invoke" => Self::Invoke,
            _ => return None,
        })
    }
}
/// Immutable types/captures selected by the binder/backend; no plan, schema object or AST is held.
#[derive(Debug)]
pub struct Lambda {
    kind: Kind,
    types: Vec<LogicalType>,
    captured: Vec<bool>,
    params: usize,
    body_type: LogicalType,
}
impl Lambda {
    pub fn new(
        kind: Kind,
        types: Vec<LogicalType>,
        captured: Vec<bool>,
        params: usize,
        body_type: LogicalType,
    ) -> Result<Self> {
        if types.len() != captured.len() + params {
            return Err(Error::internal("lambda layout and parameter count disagree"));
        }
        Ok(Self { kind, types, captured, params, body_type })
    }
    #[allow(clippy::too_many_arguments)]
    fn flush(
        &self,
        batch: &mut Batch,
        chunk: &Chunk,
        child: &Vector,
        body: &mut dyn FnMut(&Chunk) -> Result<Vector>,
        pieces: &mut Vec<Vector>,
        kept: &mut Vec<u32>,
        counts: &mut [u32],
    ) -> Result<()> {
        let len = batch.rows.len();
        let mut columns = self.carried(chunk, &batch.rows)?;
        columns.push(child.gather(&batch.elements)?);
        if self.params == 2 {
            let mut positions = Vec::with_capacity(len);
            let mut previous = None;
            let mut index = 0i64;
            for &row in &batch.rows {
                index = if previous == Some(row) { index + 1 } else { batch.first_index(row) };
                previous = Some(row);
                positions.push(index);
            }
            batch.last_index = Some((previous.unwrap_or_default(), index));
            columns
                .push(Vector::flat(LogicalType::BigInt, Data::Int64(Buffer::from_vec(positions)))?);
        }
        let inner = Chunk::with_rows(columns, len)?;
        let answers = body(&inner)?;
        match self.kind {
            Kind::Transform => {
                for &row in &batch.rows {
                    counts[row as usize] += 1;
                }
                pieces.push(answers);
            }
            Kind::Reduce | Kind::Invoke => {
                return Err(Error::internal("a lambda without elements run a batch at a time"));
            }
            Kind::Filter => {
                // row at a time: one boolean answer per element of the batch, which is at most one
                // vector's worth, and each one decides whether that element is kept.
                for (at, (&row, &element)) in batch.rows.iter().zip(&batch.elements).enumerate() {
                    if is_true(&answers.value_at(at)) {
                        counts[row as usize] += 1;
                        kept.push(element);
                    }
                }
            }
        }
        batch.rows.clear();
        batch.elements.clear();
        Ok(())
    }
    fn carried(&self, chunk: &Chunk, rows: &[u32]) -> Result<Vec<Vector>> {
        let mut columns = Vec::with_capacity(self.types.len());
        for (position, &read) in self.captured.iter().enumerate() {
            columns.push(if read {
                chunk.column(position)?.gather(rows)?
            } else {
                let ty = self.types[position].clone();
                Vector::constant(ty, Value::Null, rows.len())
            });
        }
        Ok(columns)
    }
    fn reduce(
        &self,
        flat: &Vector,
        entries: &[(u32, u32)],
        child: &Vector,
        initial: Option<&Vector>,
        chunk: &Chunk,
        body: &mut dyn FnMut(&Chunk) -> Result<Vector>,
    ) -> Result<Vector> {
        let rows = chunk.len();
        let mut answers = vec![Value::Null; rows];
        let mut active: Vec<u32> = Vec::with_capacity(rows);
        for (row, &(_, len)) in entries.iter().enumerate().take(rows) {
            if flat.is_null_at(row) {
                continue;
            }
            if len == 0 && initial.is_none() {
                return Err(Error::parameter_not_allowed(
                    "Cannot perform list_reduce on an empty input list",
                ));
            }
            active.push(row as u32);
        }
        let (mut accumulator, mut step) = match initial {
            Some(initial) => (initial.gather(&active)?, 0u32),
            None => {
                let firsts: Vec<u32> = active.iter().map(|&row| entries[row as usize].0).collect();
                (cast(&child.gather(&firsts)?, &self.body_type, false)?, 1)
            }
        };
        // The accumulator's parameter is typed by the body's first binding and what the body makes
        // is typed by its last, and the two differ when the pin's rebinding widened a decimal.
        let carried_as = self.types[self.captured.len()].clone();
        loop {
            let mut kept = Vec::with_capacity(active.len());
            let mut still = Vec::with_capacity(active.len());
            for (at, &row) in active.iter().enumerate() {
                if entries[row as usize].1 > step {
                    kept.push(at as u32);
                    still.push(row);
                } else {
                    answers[row as usize] = accumulator.try_value_at(at)?;
                }
            }
            if still.is_empty() {
                break;
            }
            if still.len() != active.len() {
                accumulator = accumulator.gather(&kept)?;
            }
            active = still;
            let len = active.len();
            let mut columns = self.carried(chunk, &active)?;
            columns.push(if accumulator.logical_type() == &carried_as {
                accumulator
            } else {
                cast(&accumulator, &carried_as, false)?
            });
            if self.params >= 2 {
                let elements: Vec<u32> =
                    active.iter().map(|&row| entries[row as usize].0 + step).collect();
                columns.push(child.gather(&elements)?);
            }
            if self.params == 3 {
                let position = Value::BigInt(i64::from(step) + 1);
                columns.push(Vector::constant(LogicalType::BigInt, position, len));
            }
            accumulator = body(&Chunk::with_rows(columns, len)?)?;
            step += 1;
        }
        Vector::from_values(self.body_type.clone(), &answers)
    }
}
impl LambdaFunction for Lambda {
    fn evaluate(
        &self,
        inputs: &[&Vector],
        chunk: &Chunk,
        body: &mut dyn FnMut(&Chunk) -> Result<Vector>,
    ) -> Result<Vector> {
        let rows = chunk.len();
        if self.kind == Kind::Invoke {
            let mut columns = Vec::with_capacity(self.types.len());
            for (position, &read) in self.captured.iter().enumerate() {
                columns.push(if read {
                    chunk.column(position)?.clone()
                } else {
                    let ty = self.types[position].clone();
                    Vector::constant(ty, Value::Null, rows)
                });
            }
            columns.extend(inputs.iter().map(|&input| input.clone()));
            return body(&Chunk::with_rows(columns, rows)?);
        }
        let (Some(list), initial) = (inputs.first(), inputs.get(1).copied()) else {
            return Err(Error::internal("a lambda over a list without the list"));
        };
        // flatten: `list_parts` reads the entries and the child of a flat list, and a list argument
        // can arrive as a constant or through a dictionary.
        let flat = list.flatten()?;
        let Some((entries, child)) = flat.list_parts() else {
            return Err(Error::internal(format!("a lambda over a {} vector", list.logical_type())));
        };
        if self.kind == Kind::Reduce {
            return self.reduce(&flat, entries, child, initial, chunk, body);
        }
        let mut batch = Batch::default();
        let mut pieces = Vec::new();
        let mut kept: Vec<u32> = Vec::new();
        let mut counts = vec![0u32; rows];
        for (row, &(start, len)) in entries.iter().enumerate().take(rows) {
            if flat.is_null_at(row) {
                continue;
            }
            for offset in 0..len {
                batch.rows.push(row as u32);
                batch.elements.push(start + offset);
                if batch.rows.len() == VECTOR_SIZE {
                    self.flush(
                        &mut batch,
                        chunk,
                        child,
                        body,
                        &mut pieces,
                        &mut kept,
                        &mut counts,
                    )?;
                }
            }
        }
        if !batch.rows.is_empty() {
            self.flush(&mut batch, chunk, child, body, &mut pieces, &mut kept, &mut counts)?;
        }
        let elements = match self.kind {
            Kind::Transform => joined(&self.body_type, pieces)?,
            Kind::Filter | Kind::Reduce | Kind::Invoke => child.gather(&kept)?,
        };
        let mut entries = Vec::with_capacity(rows);
        let mut at = 0u32;
        for &count in &counts {
            entries.push((at, count));
            at += count;
        }
        let answer = Vector::list(entries, elements)?;
        if (0..rows).any(|row| flat.is_null_at(row)) {
            return Ok(answer.with_validity(Validity::from_iter(rows, |row| !flat.is_null_at(row))));
        }
        Ok(answer)
    }
}
#[derive(Debug, Default)]
struct Batch {
    rows: Vec<u32>,
    elements: Vec<u32>,
    /// The row the last batch ended in and the position its last element had, so a list that is
    /// split across two batches keeps counting where it left off.
    last_index: Option<(u32, i64)>,
}

impl Batch {
    /// The position of the first element of `row` in this batch.
    fn first_index(&self, row: u32) -> i64 {
        match self.last_index {
            Some((last, index)) if last == row => index + 1,
            _ => 1,
        }
    }
}
fn joined(ty: &LogicalType, pieces: Vec<Vector>) -> Result<Vector> {
    match pieces.len() {
        0 => Vector::from_values(ty.clone(), &[]),
        1 => match pieces.into_iter().next() {
            // flatten: the answers become the child of the list being built, and one batch gives
            // back the same flat form the concatenation below gives several, so the child does not
            // depend on how many batches the elements took.
            Some(one) => one.flatten(),
            None => Vector::from_values(ty.clone(), &[]),
        },
        _ => {
            if let Some(joined) = brew_vector::concat(ty, &pieces)? {
                return Ok(joined);
            }
            let mut values = Vec::new();
            for piece in &pieces {
                for at in 0..piece.len() {
                    values.push(piece.try_value_at(at)?);
                }
            }
            Vector::from_values(ty.clone(), &values)
        }
    }
}

/// Every name a function that takes a lambda answers to, with the name the plan records.
///
/// The recorded name is the one the executor dispatches on and the one a wrong call is reported
/// under, which is how the aliases work everywhere else in the catalog.
pub const LAMBDA_FUNCTIONS: &[(&str, &str)] = &[
    ("list_transform", TRANSFORM),
    ("list_apply", TRANSFORM),
    ("apply", TRANSFORM),
    ("array_transform", TRANSFORM),
    ("array_apply", TRANSFORM),
    ("list_filter", FILTER),
    ("filter", FILTER),
    ("array_filter", FILTER),
    ("list_reduce", REDUCE),
    ("array_reduce", REDUCE),
    ("reduce", REDUCE),
    ("invoke", INVOKE),
];

/// Every element through the body, in order.
pub const TRANSFORM: &str = "list_transform";

/// The elements the body holds for, in order.
pub const FILTER: &str = "list_filter";

/// Every element folded into one value, left to right.
pub const REDUCE: &str = "list_reduce";

/// The body run once per row, over the arguments that follow it.
pub const INVOKE: &str = "invoke";

//! Selected implementations and their execution contracts.
use super::{
    AggregateFunction, FunctionDescriptor, FunctionId, NullBehavior, ScalarFunction,
    WindowFunction, Written,
};
use brew_common::{Error, Result, Value};
use brew_vector::Vector;
use std::sync::Arc;

/// Distinct execution contracts share registration semantics, not an execution entry point.
#[derive(Debug, Clone)]
pub enum FunctionImplementation {
    Scalar(Arc<dyn ScalarFunction>),
    Aggregate(Arc<dyn AggregateFunction>),
    Window(Arc<dyn WindowFunction>),
}
/// Selected identity and implementation lease. Independent of later registry changes.
#[derive(Debug)]
pub struct Registration<T, D = FunctionDescriptor> {
    id: FunctionId,
    version: u64,
    descriptor: D,
    implementation: T,
}
impl<T, D> Registration<T, D> {
    /// Retain a selected implementation independently of the registry that published it.
    pub fn new(version: u64, descriptor: D, implementation: T) -> Result<Self> {
        Ok(Self { id: FunctionId::allocate()?, version, descriptor, implementation })
    }

    #[must_use]
    pub fn id(&self) -> FunctionId {
        self.id
    }
    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }
    #[must_use]
    pub fn descriptor(&self) -> &D {
        &self.descriptor
    }
    #[must_use]
    pub fn implementation(&self) -> &T {
        &self.implementation
    }
}
impl<T, D> PartialEq for Registration<T, D> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl<T, D> Eq for Registration<T, D> {}
/// A registration retained by a plan and its prepared executors.
pub type BoundFunction = Arc<Registration<FunctionImplementation>>;
impl Registration<FunctionImplementation> {
    /// The selected scalar implementation, or an error if used in the wrong execution family.
    pub fn scalar(&self) -> Result<&dyn ScalarFunction> {
        match &self.implementation {
            FunctionImplementation::Scalar(f) => Ok(f.as_ref()),
            _ => Err(Error::internal("non-scalar registration used as a scalar")),
        }
    }
    /// The selected aggregate contract, retained independently of registry changes.
    pub fn aggregate(&self) -> Result<&dyn AggregateFunction> {
        match &self.implementation {
            FunctionImplementation::Aggregate(f) => Ok(f.as_ref()),
            _ => Err(Error::internal("non-aggregate registration used as an aggregate")),
        }
    }
    /// The selected dedicated window contract.
    pub fn window(&self) -> Result<&dyn WindowFunction> {
        match &self.implementation {
            FunctionImplementation::Window(f) => Ok(f.as_ref()),
            _ => Err(Error::internal("non-window registration used as a window")),
        }
    }
    pub fn return_field(&self) -> super::ReturnField<'_> {
        super::ReturnField {
            logical_type: &self.descriptor.signature.returns,
            nullability: self.descriptor.return_nullability,
        }
    }
    /// Reference frame entry point, retaining the selected result field and explicit row domain.
    pub fn evaluate_window_frame(
        &self,
        arguments: &[&Vector],
        context: &super::WindowContext<'_>,
    ) -> Result<Value> {
        self.window()?.evaluate_frame(super::WindowFunctionArgs {
            arguments,
            rows: context.position.length,
            return_field: self.return_field(),
            context,
        })
    }
    pub fn evaluate_window_partition(
        &self,
        arguments: &[&Vector],
        order: &Vector,
    ) -> Result<Option<Vector>> {
        self.window()?.evaluate_partition(super::WindowPartitionArgs {
            arguments,
            rows: order.len(),
            return_field: self.return_field(),
            order,
        })
    }
    /// Retain identity and semantic metadata while preparing query-local implementation state.
    pub fn prepared(self: &Arc<Self>, literals: &[Option<Value>]) -> Result<BoundFunction> {
        if literals.len() != self.descriptor.signature.arguments.len() {
            return Err(Error::internal("preparation literals do not match the bound signature"));
        }
        let Some(implementation) = self.scalar()?.prepare(super::ScalarPrepareArgs {
            signature: &self.descriptor.signature,
            literals,
            return_field: self.return_field(),
        }) else {
            return Ok(self.clone());
        };
        if implementation.supports_compiled_vcall() != self.scalar()?.supports_compiled_vcall()
            || implementation.builtin_lowering() != self.scalar()?.builtin_lowering()
        {
            return Err(Error::internal("preparation changed the execution admission contract"));
        }
        Ok(Arc::new(Self {
            id: self.id,
            version: self.version,
            descriptor: self.descriptor.clone(),
            implementation: FunctionImplementation::Scalar(implementation),
        }))
    }
    /// Execute and check the public batch result boundary before either backend consumes it.
    pub fn evaluate(&self, args: &[&Vector], rows: usize) -> Result<Vector> {
        self.evaluate_written(args, rows, None)
    }
    /// Preserve lazy expression diagnostics without adding planner types to the function API.
    pub fn evaluate_written(
        &self,
        args: &[&Vector],
        rows: usize,
        written: Written<'_>,
    ) -> Result<Vector> {
        self.evaluate_in_time_zone(args, rows, written, Default::default())
    }

    pub(crate) fn evaluate_in_time_zone(
        &self,
        args: &[&Vector],
        rows: usize,
        written: Written<'_>,
        time_zone: brew_common::SessionTimeZone,
    ) -> Result<Vector> {
        if args.len() != self.descriptor.signature.arguments.len()
            || args
                .iter()
                .zip(&self.descriptor.signature.arguments)
                .any(|(a, t)| a.logical_type() != t || a.len() != rows)
        {
            return Err(Error::internal(
                "registered function argument shape does not match its signature",
            ));
        }
        if self.descriptor.null_behavior == NullBehavior::Strict
            && !self.scalar()?.handles_strict_nulls()
            && !args.iter().all(|a| a.never_null())
        {
            let live: Vec<u32> = (0..rows)
                .filter(|&row| args.iter().all(|a| !a.is_null_at(row)))
                .map(|row| {
                    u32::try_from(row).map_err(|_| Error::internal("function batch too large"))
                })
                .collect::<Result<_>>()?;
            if live.len() != rows {
                if live.is_empty() {
                    return Ok(Vector::constant(
                        self.descriptor.signature.returns.clone(),
                        Value::Null,
                        rows,
                    ));
                }
                let vectors = args.iter().map(|a| a.gather(&live)).collect::<Result<Vec<_>>>()?;
                let refs: Vec<_> = vectors.iter().collect();
                let answer = self.evaluate_in_time_zone(&refs, live.len(), written, time_zone)?;
                let mut restore = vec![brew_vector::NO_ROW; rows];
                for (at, row) in live.into_iter().enumerate() {
                    restore[row as usize] = u32::try_from(at)
                        .map_err(|_| Error::internal("function batch too large"))?;
                }
                return answer.gather(&restore);
            }
        }
        let answer = self.scalar()?.evaluate(super::ScalarFunctionArgs {
            arguments: args,
            rows,
            written,
            time_zone,
            return_field: self.return_field(),
        })?;
        if answer.len() != rows || answer.logical_type() != &self.descriptor.signature.returns {
            return Err(Error::internal(
                "registered function returned an incorrect batch shape or type",
            ));
        }
        Ok(answer)
    }
}

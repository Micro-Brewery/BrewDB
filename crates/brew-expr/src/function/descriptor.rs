//! Function signatures and semantic descriptors.

use brew_common::LogicalType;

/// Whether equal arguments determine a function's result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Volatility {
    Immutable,
    Stable,
    Volatile,
}
/// How a function handles null operands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullBehavior {
    Strict,
    CalledOnNull,
}
/// When a constant call may raise its error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorBehavior {
    Foldable,
    ExecutionOnly,
}
/// Reusable semantic properties, independent of SQL type inference or an implementation handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionProperties {
    pub volatility: Volatility,
    pub side_effects: bool,
    pub errors: ErrorBehavior,
    pub parallel_safe: bool,
    pub retry_safe: bool,
}
impl Default for FunctionProperties {
    fn default() -> Self {
        Self {
            volatility: Volatility::Immutable,
            side_effects: false,
            errors: ErrorBehavior::Foldable,
            parallel_safe: true,
            retry_safe: true,
        }
    }
}
impl FunctionProperties {
    pub fn apply(self, descriptor: &mut FunctionDescriptor) {
        descriptor.volatility = self.volatility;
        descriptor.side_effects = self.side_effects;
        descriptor.errors = self.errors;
        descriptor.parallel_safe = self.parallel_safe;
        descriptor.retry_safe = self.retry_safe;
    }
    pub fn folds(self) -> bool {
        self.volatility == Volatility::Immutable
            && !self.side_effects
            && self.errors == ErrorBehavior::Foldable
    }
}
/// One exact overload and its fixed return type. Casts are resolved once by the binder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signature {
    pub arguments: Vec<LogicalType>,
    pub returns: LogicalType,
}
/// The execution family of a registered function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionKind {
    Scalar,
    Aggregate,
    Window,
}
/// A versioned semantic contract owned by its implementation package.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionDescriptor {
    pub name: String,
    pub aliases: Vec<String>,
    pub signature: Signature,
    pub kind: FunctionKind,
    pub return_nullability: super::Nullability,
    pub implementation_version: u64,
    pub volatility: Volatility,
    pub side_effects: bool,
    pub null_behavior: NullBehavior,
    pub errors: ErrorBehavior,
    pub parallel_safe: bool,
    pub retry_safe: bool,
}
impl FunctionDescriptor {
    /// An immutable scalar overload; callers explicitly opt in to other properties.
    #[must_use]
    pub fn scalar(
        name: impl Into<String>,
        arguments: Vec<LogicalType>,
        returns: LogicalType,
    ) -> Self {
        Self::immutable(name, arguments, returns, FunctionKind::Scalar, ErrorBehavior::Foldable)
    }
    /// A local aggregate overload. Its state is evaluated by an aggregate operator, rather than
    /// constant scalar folding, and its update/finalize errors belong to execution.
    #[must_use]
    pub fn aggregate(
        name: impl Into<String>,
        arguments: Vec<LogicalType>,
        returns: LogicalType,
    ) -> Self {
        Self::immutable(
            name,
            arguments,
            returns,
            FunctionKind::Aggregate,
            ErrorBehavior::ExecutionOnly,
        )
    }
    /// A dedicated window; its errors belong to execution after row description.
    #[must_use]
    pub fn window(
        name: impl Into<String>,
        arguments: Vec<LogicalType>,
        returns: LogicalType,
    ) -> Self {
        Self::immutable(
            name,
            arguments,
            returns,
            FunctionKind::Window,
            ErrorBehavior::ExecutionOnly,
        )
    }
    fn immutable(
        name: impl Into<String>,
        arguments: Vec<LogicalType>,
        returns: LogicalType,
        kind: FunctionKind,
        errors: ErrorBehavior,
    ) -> Self {
        Self {
            name: name.into(),
            aliases: Vec::new(),
            signature: Signature { arguments, returns },
            kind,
            return_nullability: super::Nullability::Unknown,
            implementation_version: 1,
            volatility: Volatility::Immutable,
            side_effects: false,
            null_behavior: NullBehavior::CalledOnNull,
            errors,
            parallel_safe: true,
            retry_safe: true,
        }
    }
    pub fn properties(&self) -> FunctionProperties {
        FunctionProperties {
            volatility: self.volatility,
            side_effects: self.side_effects,
            errors: self.errors,
            parallel_safe: self.parallel_safe,
            retry_safe: self.retry_safe,
        }
    }
    /// Whether constant evaluation is permitted by the semantic contract.
    #[must_use]
    pub fn folds(&self) -> bool {
        self.properties().folds()
    }
}

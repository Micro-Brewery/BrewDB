//! Overload declarations shared by function families and the SQL catalog.
use super::{FunctionBindArgs, Nullability, ResolvedSignature, Signature};
use brew_common::{LogicalType, Result};

/// Argument counts accepted before a final signature has been selected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arity {
    Exactly(usize),
    Between(usize, Option<usize>),
    OneOf(&'static [usize]),
}
impl Arity {
    pub const fn exactly(count: usize) -> Self {
        Self::Exactly(count)
    }
    pub const fn between(least: usize, most: usize) -> Self {
        Self::Between(least, Some(most))
    }
    pub const fn at_least(least: usize) -> Self {
        Self::Between(least, None)
    }
    pub const fn one_of(counts: &'static [usize]) -> Self {
        Self::OneOf(counts)
    }
    pub fn accepts(self, count: usize) -> bool {
        match self {
            Self::Exactly(n) => count == n,
            Self::Between(a, b) => count >= a && b.is_none_or(|b| count <= b),
            Self::OneOf(ns) => ns.contains(&count),
        }
    }
    pub const fn open(self) -> bool {
        matches!(self, Self::Between(_, None))
    }
    pub fn least(self) -> usize {
        match self {
            Self::Exactly(n) | Self::Between(n, _) => n,
            Self::OneOf(ns) => ns.iter().copied().min().unwrap_or(0),
        }
    }
    /// Representative counts for type-rule validation, including the first variadic expansion.
    pub fn counts(self) -> Vec<usize> {
        match self {
            Self::Exactly(n) => vec![n],
            Self::Between(a, b) => (a..=b.unwrap_or(a + 1)).collect(),
            Self::OneOf(ns) => ns.to_vec(),
        }
    }
    /// Catalog rows: a variadic overload is reported once, except the untyped zero-arg form.
    pub fn every_count(self) -> Vec<usize> {
        match self {
            Self::Between(0, None) => vec![0, 1],
            Self::Between(a, None) => vec![a],
            _ => self.counts(),
        }
    }
}

/// A declaration is independent of the final bound Signature. Rules remain with their family.
#[derive(Debug, Clone, Copy)]
pub struct FunctionDefinition<R> {
    pub name: &'static str,
    pub arity: Arity,
    pub shape: R,
    pub numeric_only: bool,
}
/// Family-specific typing and catalog vocabulary share the same declaration.
pub trait DeclarationRule {
    fn properties(&self, _name: &str) -> super::FunctionProperties {
        super::FunctionProperties::default()
    }
    fn declared(&self, count: usize) -> (Vec<&'static str>, &'static str);
    fn computes_variant(&self) -> bool {
        false
    }
}
/// A family supplies only its typing rule; argument-count checks are common.
pub trait SignatureRule: DeclarationRule + Sized {
    fn resolve(
        &self,
        definition: &FunctionDefinition<Self>,
        arguments: &[LogicalType],
    ) -> Result<Signature>;
    fn resolve_field(
        &self,
        definition: &FunctionDefinition<Self>,
        arguments: FunctionBindArgs<'_>,
    ) -> Result<ResolvedSignature> {
        Ok(ResolvedSignature {
            signature: definition.resolve(arguments.types)?,
            nullability: Nullability::Unknown,
        })
    }
}
impl<R> FunctionDefinition<R> {
    pub fn counts(&self) -> Vec<usize> {
        self.arity.every_count()
    }
    pub const fn open(&self) -> bool {
        self.arity.open()
    }
}
impl<R: DeclarationRule> FunctionDefinition<R> {
    pub fn properties(&self) -> super::FunctionProperties {
        self.shape.properties(self.name)
    }
    /// Construct descriptor metadata from the same declaration used for typing and the catalog.
    pub fn descriptor(
        &self,
        kind: super::FunctionKind,
        signature: &Signature,
        aliases: &[(&str, &str)],
    ) -> super::FunctionDescriptor {
        let mut descriptor = match kind {
            super::FunctionKind::Scalar => super::FunctionDescriptor::scalar(
                self.name,
                signature.arguments.clone(),
                signature.returns.clone(),
            ),
            super::FunctionKind::Aggregate => super::FunctionDescriptor::aggregate(
                self.name,
                signature.arguments.clone(),
                signature.returns.clone(),
            ),
            super::FunctionKind::Window => super::FunctionDescriptor::window(
                self.name,
                signature.arguments.clone(),
                signature.returns.clone(),
            ),
        };
        let mut properties = self.properties();
        if kind != super::FunctionKind::Scalar {
            properties.errors = super::ErrorBehavior::ExecutionOnly;
        }
        properties.apply(&mut descriptor);
        descriptor.aliases = function_aliases(self.name, aliases);
        descriptor
    }

    pub fn declared(&self, count: usize) -> (Vec<&'static str>, &'static str) {
        self.shape.declared(count)
    }
    pub fn computes_variant(&self) -> bool {
        self.shape.computes_variant()
    }
}
impl<R: SignatureRule> FunctionDefinition<R> {
    pub fn resolve_field(&self, arguments: FunctionBindArgs<'_>) -> Result<ResolvedSignature> {
        arguments.validate()?;
        self.shape.resolve_field(self, arguments)
    }
    pub fn resolve(&self, arguments: &[LogicalType]) -> Result<Signature> {
        if !self.arity.accepts(arguments.len()) {
            return Err(brew_common::Error::binder(format!(
                "No function matches the given name and argument types '{}({})'. You might need to add explicit type casts.",
                self.name,
                arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
            )));
        }
        self.shape.resolve(self, arguments)
    }
}

/// Canonical and alias spelling comes from one family-owned list for registration and metadata.
pub fn function_names<'a>(
    name: &'a str,
    aliases: &'a [(&'a str, &'a str)],
) -> impl Iterator<Item = &'a str> {
    std::iter::once(name).chain(
        aliases.iter().filter(move |(_, canonical)| *canonical == name).map(|(alias, _)| *alias),
    )
}
pub fn function_aliases(name: &str, aliases: &[(&str, &str)]) -> Vec<String> {
    function_names(name, aliases).skip(1).map(str::to_owned).collect()
}

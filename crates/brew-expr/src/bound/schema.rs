//! Output fields and their column bindings in a query plan.

use super::ColumnBinding;
use brew_common::{Error, Field, LogicalType, Result};

/// One operator's output fields paired with their query-local identities.
///
/// Bindings distinguish columns with the same name, including two references to the same
/// table in a self-join. Their positions are the input slots for downstream expressions.
///
/// The fields and the bindings are parallel and always the same length, which [`BoundSchema::new`]
/// checks. They are two vectors rather than a vector of pairs because a caller almost always wants
/// one of them whole: the result set wants the names and the types, and the expression evaluator
/// wants to search the bindings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundSchema {
    fields: Vec<Field>,
    bindings: Vec<ColumnBinding>,
}

impl BoundSchema {
    /// A schema of `fields`, bound at `bindings`.
    ///
    /// # Errors
    ///
    /// If the two are not the same length, which would make a binding resolve to the wrong column
    /// or to no column at all.
    pub fn new(fields: Vec<Field>, bindings: Vec<ColumnBinding>) -> Result<Self> {
        if fields.len() != bindings.len() {
            return Err(Error::internal(format!(
                "a schema of {} fields and {} bindings",
                fields.len(),
                bindings.len()
            )));
        }
        Ok(Self { fields, bindings })
    }

    /// A schema of `fields` numbered from zero against `table`.
    ///
    /// The common case, since an operator that introduces columns numbers them in the order it
    /// produces them and the binder does the same.
    ///
    /// # Panics
    ///
    /// If there are more than `u32::MAX` fields, which is the bound a binding's position already
    /// carries.
    #[must_use]
    pub fn numbered(fields: Vec<Field>, table: u32) -> Self {
        let bindings = (0..fields.len())
            .map(|at| {
                ColumnBinding::new(
                    table,
                    u32::try_from(at).expect("a schema this wide cannot be built"),
                )
            })
            .collect();
        Self { fields, bindings }
    }

    /// A schema with no columns.
    #[must_use]
    pub fn empty() -> Self {
        Self { fields: Vec::new(), bindings: Vec::new() }
    }

    /// The fields, in output order.
    #[must_use]
    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    /// The bindings, in output order.
    #[must_use]
    pub fn bindings(&self) -> &[ColumnBinding] {
        &self.bindings
    }

    /// How many columns.
    #[must_use]
    pub fn width(&self) -> usize {
        self.fields.len()
    }

    /// Whether there are no columns.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// The column types, in order.
    #[must_use]
    pub fn types(&self) -> Vec<LogicalType> {
        self.fields.iter().map(|field| field.ty.clone()).collect()
    }

    /// The column names, in order.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        self.fields.iter().map(|field| field.name.clone()).collect()
    }

    /// Where a binding sits in the output.
    ///
    /// A linear scan. An operator's schema is as wide as the query is, which is tens of columns on
    /// the widest ClickBench query, and a hash map of tens of entries rebuilt per operator costs
    /// more than the scans it saves.
    #[must_use]
    pub fn position_of(&self, binding: ColumnBinding) -> Option<usize> {
        self.bindings.iter().position(|held| *held == binding)
    }

    /// The left schema's columns followed by the right schema's, which is what a join produces.
    #[must_use]
    pub fn concat(left: &Self, right: &Self) -> Self {
        let mut fields = left.fields.clone();
        fields.extend(right.fields.iter().cloned());
        let mut bindings = left.bindings.clone();
        bindings.extend(right.bindings.iter().copied());
        Self { fields, bindings }
    }
}

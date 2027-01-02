//! Shared logical fields, result schemas and stable table columns.
//!
//! A [`Schema`] holds only [`Field`] values. Query projections may repeat names
//! or introduce expressions with no underlying table column. A [`Column`]
//! pairs a field with an identity scoped to one table. Owners of table
//! definitions enforce uniqueness, manage ID allocation and store constraints.

use std::{fmt, str::FromStr};

use crate::error::BrewError;
use crate::types::LogicalType;

/// Lightweight logical column descriptor for query outputs, projections, and wire headers.
///
/// Intentionally omits table-level `ColumnId`, defaults, and uniqueness constraints.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Field {
    pub name: String,
    pub logical_type: LogicalType,
    pub nullable: bool,
}

impl Field {
    /// Creates a new logical field.
    pub fn new(name: impl Into<String>, logical_type: LogicalType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            logical_type,
            nullable,
        }
    }

    /// Creates a non-nullable logical field.
    pub fn non_null(name: impl Into<String>, logical_type: LogicalType) -> Self {
        Self::new(name, logical_type, false)
    }

    /// Creates a nullable logical field.
    pub fn nullable(name: impl Into<String>, logical_type: LogicalType) -> Self {
        Self::new(name, logical_type, true)
    }

    /// Validates the field's [`LogicalType`] recursively.
    ///
    /// Does not reject empty or duplicate names so anonymous/derived expressions
    /// and duplicate SQL projections remain valid.
    pub fn validate(&self) -> Result<(), BrewError> {
        self.logical_type.validate()
    }
}

impl fmt::Display for Field {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.nullable {
            write!(f, "{}: {}", self.name, self.logical_type)
        } else {
            write!(f, "{}: {} NOT NULL", self.name, self.logical_type)
        }
    }
}

/// Stable identifier within one table. Zero is reserved as a sentinel.
///
/// Renaming or reordering preserves the ID. Dropped IDs cannot be reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct ColumnId(u32);

impl ColumnId {
    /// Zero sentinel column identifier.
    pub const ZERO: Self = Self(0);
    /// Maximum representable column identifier.
    pub const MAX: Self = Self(u32::MAX);

    #[inline]
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    #[inline]
    pub const fn get(self) -> u32 {
        self.0
    }

    #[inline]
    pub const fn next_checked(self) -> Option<Self> {
        self.checked_add(1)
    }

    #[inline]
    pub const fn checked_add(self, rhs: u32) -> Option<Self> {
        match self.0.checked_add(rhs) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    #[inline]
    pub const fn checked_sub(self, rhs: u32) -> Option<Self> {
        match self.0.checked_sub(rhs) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }
}

impl fmt::Display for ColumnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for ColumnId {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<u32>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid ColumnId `{s}`: {e}")))
    }
}

/// A field with a stable table-local identity across schema versions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub id: ColumnId,
    pub field: Field,
}

/// Ordered sequence of logical [`Field`] descriptors.
///
/// Explicitly permits duplicate field names (e.g. `SELECT e.id, m.id` self-joins,
/// `SELECT a, a` duplicate projections) and expression-derived fields with no `ColumnId`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct Schema {
    fields: Vec<Field>,
}

impl Schema {
    /// Creates a logical schema from an ordered list of fields.
    pub fn new(fields: Vec<Field>) -> Self {
        Self { fields }
    }

    /// Creates an empty logical schema with zero columns.
    #[inline]
    pub const fn empty() -> Self {
        Self { fields: Vec::new() }
    }

    /// Returns all fields as a slice.
    #[inline]
    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    /// Returns the field at ordinal `index`, if in bounds.
    #[inline]
    pub fn field(&self, index: usize) -> Option<&Field> {
        self.fields.get(index)
    }

    /// Number of columns in this schema.
    #[inline]
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    /// Returns `true` if this schema contains zero columns.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// Iterates over all [`Field`] descriptors in ordinal order.
    #[inline]
    pub fn iter(&self) -> std::slice::Iter<'_, Field> {
        self.fields.iter()
    }

    /// Iterates over the [`LogicalType`] of each column in ordinal order.
    #[inline]
    pub fn types(&self) -> impl ExactSizeIterator<Item = &LogicalType> + DoubleEndedIterator + '_ {
        self.fields.iter().map(|f| &f.logical_type)
    }

    /// Iterates over the column names in ordinal order.
    #[inline]
    pub fn names(&self) -> impl ExactSizeIterator<Item = &str> + DoubleEndedIterator + '_ {
        self.fields.iter().map(|f| f.name.as_str())
    }

    /// Returns the ordinal index of the first field matching `name`, if any.
    pub fn index_of_first(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }

    /// Returns all ordinal indices matching `name` (supporting duplicate projection names).
    pub fn indices_of(&self, name: &str) -> Vec<usize> {
        self.fields
            .iter()
            .enumerate()
            .filter_map(|(idx, f)| (f.name == name).then_some(idx))
            .collect()
    }

    /// Projects a new logical [`Schema`] selecting columns at `indices` (duplicates allowed,
    /// e.g. `SELECT a, a`).
    pub fn project(&self, indices: &[usize]) -> Result<Self, BrewError> {
        let mut out = Vec::with_capacity(indices.len());
        for &idx in indices {
            let field = self.fields.get(idx).ok_or_else(|| {
                BrewError::invalid_input(format!(
                    "schema projection index {idx} out of bounds for {} columns",
                    self.fields.len()
                ))
            })?;
            out.push(field.clone());
        }
        Ok(Self { fields: out })
    }

    /// Validates every field's [`LogicalType`] recursively.
    ///
    /// Intentionally does **not** enforce field-name uniqueness.
    pub fn validate(&self) -> Result<(), BrewError> {
        for field in &self.fields {
            field.validate()?;
        }
        Ok(())
    }

    /// Consumes the schema and returns its underlying field vector.
    #[inline]
    pub fn into_fields(self) -> Vec<Field> {
        self.fields
    }
}

impl From<Vec<Field>> for Schema {
    #[inline]
    fn from(fields: Vec<Field>) -> Self {
        Self::new(fields)
    }
}

impl FromIterator<Field> for Schema {
    fn from_iter<T: IntoIterator<Item = Field>>(iter: T) -> Self {
        Self::new(iter.into_iter().collect())
    }
}

impl IntoIterator for Schema {
    type Item = Field;
    type IntoIter = std::vec::IntoIter<Field>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.fields.into_iter()
    }
}

impl<'a> IntoIterator for &'a Schema {
    type Item = &'a Field;
    type IntoIter = std::slice::Iter<'a, Field>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.fields.iter()
    }
}

impl fmt::Display for Schema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("(")?;
        for (i, field) in self.fields.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{field}")?;
        }
        f.write_str(")")
    }
}

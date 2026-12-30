//! Schema-free hot-path execution batch [`Chunk`] (Route B, DuckDB / Velox separation).
//!
//! Aligned with `docs/zh/design/vector-engine.md` §1.2 & §3.3 and `brew_common::Schema`:
//! - Hot-path `Chunk` intentionally carries **only** `columns: Vec<Vector>`, `row_count: usize`,
//!   and `selection: Option<Selection>` — never `Arc<Schema>`.
//! - Pure logical schema metadata (`brew_common::Schema`) is held once at the plan/operator/
//!   protocol boundary and verified on demand via [`Chunk::validate_against`].
//! - Explicitly separates [`Chunk::row_count`] (raw column length) from [`Chunk::active_row_count`]
//!   (surviving filtered rows) and omits an ambiguous `len()` alias (`P2-1`).

use brew_common::{BrewError, LogicalType, Schema};

use crate::constants::MAX_VECTOR_CHUNK_SIZE;
use crate::selection::Selection;
use crate::vector::Vector;

/// Schema-free hot-path columnar execution batch.
///
/// Always `'static + Send + Sync`.
#[derive(Debug, Clone)]
pub struct Chunk {
    columns: Vec<Vector>,
    row_count: usize,
    selection: Option<Selection>,
}

impl Chunk {
    /// Constructs a validated unfiltered [`Chunk`] enforcing `row_count <= MAX_VECTOR_CHUNK_SIZE`
    /// (`65_536`) and uniform column lengths matching `row_count`.
    pub fn new(row_count: usize, columns: Vec<Vector>) -> Result<Self, BrewError> {
        Self::with_selection(row_count, columns, None)
    }

    /// Constructs a validated [`Chunk`] with an optional [`Selection`], enforcing
    /// `row_count <= MAX_VECTOR_CHUNK_SIZE`.
    pub fn with_selection(
        row_count: usize,
        columns: Vec<Vector>,
        selection: Option<Selection>,
    ) -> Result<Self, BrewError> {
        Self::with_max_rows(row_count, columns, selection, MAX_VECTOR_CHUNK_SIZE)
    }

    /// Constructs a validated [`Chunk`] against an explicit upper row bound `max_rows`
    /// (for operators enforcing a runtime-configured `vector.chunk_size`).
    pub fn with_max_rows(
        row_count: usize,
        columns: Vec<Vector>,
        selection: Option<Selection>,
        max_rows: usize,
    ) -> Result<Self, BrewError> {
        if row_count > max_rows {
            return Err(BrewError::invalid_input(format!(
                "Chunk row_count {row_count} exceeds maximum allowed batch size {max_rows}"
            )));
        }

        for (idx, col) in columns.iter().enumerate() {
            if col.len() != row_count {
                return Err(BrewError::invalid_input(format!(
                    "Chunk column[{idx}] len {} does not match chunk row_count {row_count}",
                    col.len()
                )));
            }
        }

        if let Some(sel) = &selection
            && sel.source_rows() != row_count
        {
            return Err(BrewError::invalid_input(format!(
                "Chunk selection source_rows {} does not match chunk row_count {row_count}",
                sel.source_rows()
            )));
        }

        Ok(Self {
            columns,
            row_count,
            selection,
        })
    }

    /// Creates a zero-column chunk carrying `row_count` rows (e.g., for `SELECT COUNT(*)`).
    pub fn new_zero_cols(
        row_count: usize,
        selection: Option<Selection>,
    ) -> Result<Self, BrewError> {
        Self::with_selection(row_count, Vec::new(), selection)
    }

    /// Raw logical row count of every column prior to applying [`Self::selection`].
    #[inline]
    pub const fn row_count(&self) -> usize {
        self.row_count
    }

    /// Number of surviving active rows after applying [`Self::selection`].
    #[inline]
    pub fn active_row_count(&self) -> usize {
        self.selection
            .as_ref()
            .map_or(self.row_count, Selection::kept)
    }

    /// Returns `true` when at least one active row survives (`active_row_count() > 0`).
    #[inline]
    pub fn has_active_rows(&self) -> bool {
        self.active_row_count() > 0
    }

    /// Returns `true` when zero active rows survive (`active_row_count() == 0`).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.active_row_count() == 0
    }

    /// Number of columns in the batch.
    #[inline]
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// All column vectors in ordinal order.
    #[inline]
    pub fn columns(&self) -> &[Vector] {
        &self.columns
    }

    /// Returns the column vector at ordinal `index`.
    #[inline]
    pub fn column(&self, index: usize) -> Option<&Vector> {
        self.columns.get(index)
    }

    /// Iterates over the [`LogicalType`] of every column in ordinal order,
    /// mirroring [`Schema::types`].
    #[inline]
    pub fn types(&self) -> impl ExactSizeIterator<Item = &LogicalType> + DoubleEndedIterator + '_ {
        self.columns.iter().map(Vector::logical_type)
    }

    /// Boundary validation against a logical [`Schema`]:
    /// 1. Validates `schema.validate()`.
    /// 2. Enforces `self.column_count() == schema.len()`.
    /// 3. For every column: enforces exact [`LogicalType`] equality and, when `!field.nullable`,
    ///    enforces zero NULLs across the column (authoritative via single-authority `Validity`).
    pub fn validate_against(&self, schema: &Schema) -> Result<(), BrewError> {
        schema.validate()?;
        if self.columns.len() != schema.len() {
            return Err(BrewError::invalid_input(format!(
                "Chunk column count {} does not match schema column count {}",
                self.columns.len(),
                schema.len()
            )));
        }
        for (idx, (col, field)) in self.columns.iter().zip(schema.fields().iter()).enumerate() {
            if col.logical_type() != &field.logical_type {
                return Err(BrewError::type_error(format!(
                    "Chunk column[{idx}] (`{}`) logical type `{}` does not match schema type `{}`",
                    field.name,
                    col.logical_type(),
                    field.logical_type
                )));
            }
            if !field.nullable && col.null_count() > 0 {
                return Err(BrewError::constraint_violation(format!(
                    "Chunk column[{idx}] (`{}`) is non-nullable but contains {} NULL value(s)",
                    field.name,
                    col.null_count()
                )));
            }
        }
        Ok(())
    }

    /// Optional lazy row [`Selection`].
    ///
    /// - `None`: unfiltered (`0..row_count` all active).
    /// - `Some(sel)` with `sel.kept() == 0`: empty selection (0 active rows).
    #[inline]
    pub const fn selection(&self) -> Option<&Selection> {
        self.selection.as_ref()
    }

    /// Applies an additional filter `selection` (intersecting via word-level `&` if this chunk
    /// already carries a `Selection`), returning a new [`Chunk`] sharing the column handles.
    pub fn with_applied_selection(&self, selection: Selection) -> Result<Self, BrewError> {
        if selection.source_rows() != self.row_count {
            return Err(BrewError::invalid_input(format!(
                "applied selection source_rows {} does not match chunk row_count {}",
                selection.source_rows(),
                self.row_count
            )));
        }
        let merged = match &self.selection {
            None => selection,
            Some(existing) => existing.and(&selection)?,
        };
        Ok(Self {
            columns: self.columns.clone(),
            row_count: self.row_count,
            selection: Some(merged),
        })
    }

    /// Slices the chunk over raw row window `[offset .. offset + new_len)`, slicing every column
    /// and rebasing `selection` if present.
    ///
    /// Slicing is O(1) zero-copy when column buffers are `Shared`/`Pinned`; `Owned` column
    /// buffers copy unless frozen first via [`crate::Buffer::into_page`].
    pub fn slice(&self, offset: usize, new_len: usize) -> Result<Self, BrewError> {
        let end = offset.checked_add(new_len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Chunk::slice overflow: offset={offset}, len={new_len}"
            ))
        })?;
        if end > self.row_count {
            return Err(BrewError::invalid_input(format!(
                "Chunk::slice out of bounds: range {offset}..{end} exceeds row_count {}",
                self.row_count
            )));
        }

        let mut sliced_cols = Vec::with_capacity(self.columns.len());
        for col in &self.columns {
            sliced_cols.push(col.slice(offset, new_len)?);
        }
        let sliced_sel = match &self.selection {
            Some(sel) => Some(sel.slice(offset, new_len)?),
            None => None,
        };

        Ok(Self {
            columns: sliced_cols,
            row_count: new_len,
            selection: sliced_sel,
        })
    }

    /// Returns `true` if any column inside this chunk borrows a `Pinned` cache block.
    #[inline]
    pub fn is_pinned(&self) -> bool {
        self.columns.iter().any(Vector::is_pinned)
    }

    /// Returns a detached copy guaranteed to hold zero [`crate::ErasedBufferPin`] references.
    pub fn detach_pin(&self) -> Self {
        Self {
            columns: self.columns.iter().map(Vector::detach_pin).collect(),
            row_count: self.row_count,
            selection: self.selection.clone(),
        }
    }

    /// Detaches all `Pinned` cache-block references across all columns in place.
    pub fn detach_pin_in_place(&mut self) {
        for col in &mut self.columns {
            col.detach_pin_in_place();
        }
    }

    /// Exact aggregate owned heap capacity bytes across all columns and any `Selection`.
    #[inline]
    pub fn owned_bytes(&self) -> usize {
        let col_bytes: usize = self.columns.iter().map(Vector::owned_bytes).sum();
        let sel_bytes = self.selection.as_ref().map_or(0, Selection::owned_bytes);
        col_bytes + sel_bytes
    }

    /// Per-column non-deduplicated sum of backing shared page bytes across all columns.
    ///
    /// Note (`P2-5`): when multiple columns share the same backing `Arc` (e.g., single-file
    /// `SHARED_DICT`), this returns a fast per-column upper-bound estimate rather than
    /// deduplicating by `Arc` pointer.
    #[inline]
    pub fn shared_page_bytes(&self) -> usize {
        self.columns.iter().map(Vector::shared_page_bytes).sum()
    }

    /// Aggregate borrowed pinned slice bytes across all columns.
    #[inline]
    pub fn pinned_bytes(&self) -> usize {
        self.columns.iter().map(Vector::pinned_bytes).sum()
    }
}

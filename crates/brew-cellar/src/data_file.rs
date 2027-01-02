//! Table-relative metadata of immutable data files.
use crate::{SequenceNumber, TableId, TableMetadata};
use brew_common::{BrewError, BrewResult};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};

/// Compact table-local file number used by row locators.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct FileSeq(pub NonZeroU64);

impl FileSeq {
    /// Canonical native file key under the immutable table root. Each directory
    /// covers 2^16 numbers. Directory width expands for large numbers.
    pub fn relative_path(self) -> String {
        let id = self.0.get();
        format!("data/{:04x}/{id:016x}.vortex", id >> 16)
    }
}

/// One durably reserved table-local interval, shared by the writer's workers.
/// Drop abandons every unused number. Neither recovery nor snapshot rollback
/// may decrease the catalog high-water mark or reconstruct a partly used range.
#[derive(Debug)]
pub struct FileSeqRange {
    table_id: TableId,
    last_issued: AtomicU64,
    high_water: u64,
}

impl FileSeqRange {
    /// Reserve (previous, previous + count]. The initial high-water mark is zero.
    ///
    /// The catalog callback must fence the writer and atomically compare and
    /// advance this table's durable high-water mark from the second argument to
    /// the third. Only a confirmed, newly successful advance may return Ok.
    /// A conflict, cancellation or ambiguous result yields no usable range.
    /// Retry from a fresh catalog read, never by claiming an earlier advance.
    pub async fn reserve<F: Future<Output = BrewResult<()>>>(
        table_id: TableId,
        previous: u64,
        count: u64,
        persist: impl FnOnce(TableId, u64, u64) -> F,
    ) -> BrewResult<Self> {
        if count == 0 {
            return Err(BrewError::invalid_input("empty file sequence reservation"));
        }
        let high_water = previous.checked_add(count).ok_or_else(|| {
            BrewError::resource_exhausted("file sequence reservation exceeds u64")
        })?;
        persist(table_id, previous, high_water).await?;
        Ok(Self {
            table_id,
            last_issued: AtomicU64::new(previous),
            high_water,
        })
    }

    /// Table whose catalog owns this reservation.
    pub fn table_id(&self) -> TableId {
        self.table_id
    }

    /// Issue one number or return None when the writer needs a new range.
    pub fn try_next(&self) -> Option<FileSeq> {
        // Only uniqueness is synchronized here. The range itself is published
        // after durable confirmation. Store the last issued value so MAX fits.
        self.last_issued
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                (last < self.high_water).then(|| last + 1)
            })
            .ok()
            .and_then(|last| NonZeroU64::new(last + 1))
            .map(FileSeq)
    }
}

/// Identity of a physical generation of files, independent of commit order.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct GenerationId(pub NonZeroU64);

/// Description of one immutable file. Its table is implicit in the enclosing metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataFile {
    pub file_seq: FileSeq,
    pub generation_id: GenerationId,
    pub row_count: u64,
    pub byte_size: u64,
    pub min_seq: SequenceNumber,
    pub max_seq: SequenceNumber,
    pub schema_id: u32,
    pub partition_spec_id: u32,
    pub sort_order_id: u32,
    /// In partition field order. None denotes SQL NULL, distinct from empty bytes.
    /// Scalar encodings belong to the partition writer, so this layer only
    /// checks the shape and nullability of these opaque tags.
    pub partition: Vec<Option<Vec<u8>>>,
}

pub(crate) fn validate_bounds(
    row_count: u64,
    byte_size: u64,
    min_seq: SequenceNumber,
    max_seq: SequenceNumber,
) -> BrewResult<()> {
    // Row locators address the last row by a zero-based u32 index.
    if row_count == 0 || row_count > u64::from(u32::MAX) + 1 || byte_size == 0 {
        return Err(BrewError::invalid_input(
            "invalid file row count or byte size",
        ));
    }
    if !min_seq.is_valid_row_seq() || min_seq > max_seq {
        return Err(BrewError::invalid_input("invalid file sequence range"));
    }
    Ok(())
}

impl DataFile {
    pub(crate) fn validate_bounds(&self) -> BrewResult<()> {
        validate_bounds(self.row_count, self.byte_size, self.min_seq, self.max_seq)
    }

    /// Resolve the exact definitions used at write time, even after evolution.
    pub fn validate(&self, metadata: &TableMetadata) -> BrewResult<()> {
        self.validate_bounds()?;
        let schema = metadata
            .schema(self.schema_id)
            .ok_or_else(|| BrewError::invalid_input("unknown file schema"))?;
        let spec = metadata
            .partition_spec(self.partition_spec_id)
            .ok_or_else(|| BrewError::invalid_input("unknown file partition spec"))?;
        let order = metadata
            .sort_order(self.sort_order_id)
            .ok_or_else(|| BrewError::invalid_input("unknown file sort order"))?;
        spec.validate(schema)?;
        order.validate(schema)?;
        if spec.fields.len() != self.partition.len() {
            return Err(BrewError::invalid_input(
                "partition tag count does not match spec",
            ));
        }
        for (field, tag) in spec.fields.iter().zip(&self.partition) {
            if tag.is_none()
                && schema
                    .column(field.source_id)
                    .is_some_and(|column| !column.field.nullable)
            {
                return Err(BrewError::invalid_input(
                    "null partition tag for non-null source",
                ));
            }
        }
        Ok(())
    }
}

use crate::{
    concat::concat,
    encoding,
    footer::{self, Directory},
};
use brew_common::{BrewError, BrewResult, Schema};
use brew_vector::{Chunk, MAX_VECTOR_CHUNK_SIZE};
use std::{ops::Range, sync::Arc};

/// In-memory Vortex reader. Opening verifies the file directory; individual
/// column segments are checked only when projected and read.
#[derive(Debug)]
pub struct VortexReader {
    data: Arc<[u8]>,
    index: Directory,
}

impl VortexReader {
    /// Open a complete file with embedded schema.
    pub fn open(data: Arc<[u8]>) -> BrewResult<Self> {
        let index = footer::parse(&data)?;
        Ok(Self { data, index })
    }
    /// File columns in physical order.
    pub fn schema(&self) -> &Schema {
        &self.index.schema
    }
    /// Total rows across all chunks.
    pub fn row_count(&self) -> u64 {
        self.index.rows
    }
    /// Physical row interval of the flat segment containing `row` in one
    /// column. Boundaries can differ by column. No segment payload is read.
    pub fn segment_range(&self, column: usize, row: u64) -> BrewResult<Range<u64>> {
        let parts = self
            .index
            .columns
            .get(column)
            .ok_or_else(|| BrewError::invalid_input("Vortex projection out of bounds"))?;
        let i = parts.partition_point(|p| p.rows.end <= row);
        parts
            .get(i)
            .filter(|part| part.rows.contains(&row))
            .map(|part| part.rows.clone())
            .ok_or_else(|| BrewError::invalid_input("Vortex row out of bounds"))
    }

    /// Read an absolute physical row range in projection order. A read
    /// returns at most one batch; repeated column indices are allowed.
    pub fn read(&self, projection: &[usize], range: Range<u64>) -> BrewResult<Chunk> {
        if range.start > range.end
            || range.end > self.row_count()
            || range.end - range.start > MAX_VECTOR_CHUNK_SIZE as u64
        {
            return Err(BrewError::invalid_input("invalid Vortex row range"));
        }
        let mut columns = Vec::with_capacity(projection.len());
        for &c in projection {
            let field = self
                .schema()
                .field(c)
                .ok_or_else(|| BrewError::invalid_input("Vortex projection out of bounds"))?;
            let mut pieces = vec![];
            let parts = &self.index.columns[c];
            let first = parts.partition_point(|p| p.rows.end <= range.start);
            for part in &parts[first..] {
                if part.rows.start >= range.end {
                    break;
                }
                let start = range.start.max(part.rows.start);
                let end = range.end.min(part.rows.end);
                if start == end {
                    continue;
                }
                let v = encoding::decode(
                    &self.data[part.bytes.clone()],
                    &field.logical_type,
                    field.nullable,
                    (part.rows.end - part.rows.start) as usize,
                    &self.index.arrays,
                )?;
                pieces.push(if start == part.rows.start && end == part.rows.end {
                    v
                } else {
                    v.slice((start - part.rows.start) as usize, (end - start) as usize)?
                });
            }
            columns.push(concat(&field.logical_type, pieces)?);
        }
        Chunk::new((range.end - range.start) as usize, columns)
    }
}

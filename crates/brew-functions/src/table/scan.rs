use brew_common::{Error, Field, Provenance, Result, Stat};
use brew_storage::table_scanner::{ScanRequest, TableStatistics};

#[derive(Debug, Clone)]
pub(super) struct ExactRowStatistics {
    pub(super) rows: u64,
}

impl TableStatistics for ExactRowStatistics {
    fn row_count(&self) -> Option<Stat<u64>> {
        Some(Stat::exact(self.rows, Provenance::RowCount))
    }
}

pub(super) fn projection_indices(
    schema: &[Field],
    request: &ScanRequest,
) -> Result<(Vec<usize>, Vec<Field>)> {
    if request.count_only {
        return Ok((Vec::new(), Vec::new()));
    }
    let requested = &request.columns;
    let indices = if requested.is_empty() {
        (0..schema.len()).collect::<Vec<_>>()
    } else {
        for &idx in requested {
            if idx >= schema.len() {
                return Err(Error::invalid_input(format!(
                    "table function column index {idx} out of bounds for schema of {} columns",
                    schema.len()
                )));
            }
        }
        requested.to_vec()
    };
    let projected = indices.iter().map(|&idx| schema[idx].clone()).collect();
    Ok((indices, projected))
}

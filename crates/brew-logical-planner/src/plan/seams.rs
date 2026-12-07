//! Which seams each kind of node sits on.
//!
//! This lives beside the node definition rather than in whoever asks, because two things ask and
//! they have to agree. `EXPLAIN` reads it to decide whether a line gets the reference marker, and
//! the executor reads it to decide what the metrics document says ran. A plan printed as all
//! reference and the same plan measured as something else would be a pair of answers where only one
//! can be right, and the one somebody quotes would be whichever they happened to look at.

use brew_common::seam::SeamId;

/// The seams an operator's answer depends on.
///
/// The operator's own seams rather than every seam a query touches. A scan sits on how a column is
/// carried and on when a column is read, a join sits on how its build side is made probeable and on
/// the three hash seams under that, and a limit sits on nothing at all because there is one way to
/// count to ten.
#[must_use]
pub fn seams_of(node: &dyn crate::plan::LogicalOperator) -> &'static [SeamId] {
    // None of the four, which is the point of the operator. There is no build to tune, no
    // runtime filter to push, no key to hash and no hash function to choose. What it has
    // instead is a gather, and the seam that names a gather is the vector form one.

    node.seams()
}

#[cfg(test)]
mod tests {
    use crate as logical;
    use brew_common::seam::SeamId;

    use super::seams_of;
    use crate::plan::types::Bound;

    #[test]
    fn an_operator_with_one_way_to_do_its_job_sits_on_no_seam() {
        let limit =
            Box::new(logical::Limit { input: 0, count: Bound::Rows(10), offset: Bound::Rows(0) })
                as Box<dyn crate::plan::LogicalOperator>;
        assert!(seams_of(limit.as_ref()).is_empty());
        assert!(seams_of(&logical::Dummy).is_empty());
    }

    #[test]
    fn a_filter_sits_on_the_seam_a_filter_actually_chooses_from() {
        // The chunk compaction seam is the one with a registry, so this is the entry that decides
        // what a filter's row in the metrics document says.
        let seams = seams_of(&logical::Filter { input: 0, predicate: 0 });
        assert!(seams.contains(&SeamId::ChunkCompaction), "{seams:?}");
    }
}

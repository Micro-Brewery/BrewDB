//! Batch execution of a higher-order collection function with a prepared body capability.
use brew_common::Result;
use brew_vector::{Chunk, Vector};
use std::fmt::Debug;
pub type LambdaBody<'a> = &'a mut dyn FnMut(&Chunk) -> Result<Vector>;
/// The function owns collection computation; the backend owns evaluation of the supplied body.
pub trait LambdaFunction: Debug + Send + Sync {
    fn evaluate(
        &self,
        arguments: &[&Vector],
        chunk: &Chunk,
        body: LambdaBody<'_>,
    ) -> Result<Vector>;
}

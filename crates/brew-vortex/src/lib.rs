//! In-memory Vortex files over BrewDB's native batches. The file boundary
//! uses the standard Vortex container and a deliberately small codec set.

mod concat;
mod dtype;
mod encoding;
mod fb;
mod footer;
mod layout;
mod reader;
mod writer;

pub use reader::VortexReader;
pub use writer::VortexWriter;

use brew_common::BrewError;

fn corrupt(error: impl std::fmt::Display) -> BrewError {
    BrewError::corruption(format!("invalid Vortex file: {error}"))
}

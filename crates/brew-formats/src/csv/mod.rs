//! The CSV reader and writer, including dialect sniffing and type inference.
//!
//! Rank 5 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
//!
//! A CSV file says nothing about itself. The delimiter, the quote, whether the first line names the
//! columns and what type each column holds are all conventions, and a reader that has to be told
//! them is a reader every loader script in the world has to be rewritten for. So this sniffs, the
//! way DuckDB does, and every rule in it was read off duckdb v1.4.1 rather than reasoned about.
//! Where the two differ, the difference is written down next to the code, because a sniffer that
//! quietly disagrees produces a column of the wrong type and that is a wrong answer rather than a
//! slow query.
//!
//! Three pieces. [`scan`] turns bytes into fields, [`dialect`] works out the punctuation by running
//! the scanner under each candidate and seeing which one is consistent, and [`infer`] walks a ladder
//! of types to find the first one every value in a column fits. [`Reader`] is the three of them over
//! a file, handing back chunks.
//!
//! [`combine`] is the fourth, and it is there because a read can cover more than one file.
//! `read_csv('data/*.csv')` sniffs the first few files the pattern matched and combines the
//! answers, since a file that says nothing about itself cannot be the one file whose word is taken
//! the way a Parquet footer is.
//!
//! [`split`] is the fifth, and it is there because a file can be large. It cuts one file into
//! ranges that are read on separate threads, and has each range guess where its first record
//! starts so that the threads do not have to wait for each other to find out.
//!
//! [`write`](mod@write) is the sixth: a pure streaming CSV writer generic over `std::io::Write`, supporting
//! configurable header, delimiter, quote, escape, null representation, and `FORCE_QUOTE`.

pub mod combine;
mod convert;
pub mod dialect;
pub mod infer;
pub mod reader;
pub mod scan;
pub mod split;
pub mod write;

pub use combine::{can_cast, disagreements, merge, mismatch};
pub use dialect::{Dialect, Given, Retype};
pub use reader::Reader;
pub use split::{Part, Split};
pub use write::Writer;

/// The crate this rank belongs to, so that the layer check has something to read.
pub const RANK: u8 = 4;

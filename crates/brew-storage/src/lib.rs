//! Blocks, row groups, column chunks, statistics and the buffer manager.
//!
//! Rank 2 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
//!
//! This crate is allowed `unsafe`, per `docs/specs/16-testing.md` section 16.7. Every block carries
//! the invariant that makes it sound, and the lint in the workspace manifest is what turns that
//! into a build failure rather than a habit.

//! [`MemoryTable`] and the hot/frozen stripe, delete-vector and undo structures define row storage
//! and visibility primitives. `brew-storage-cask` owns persistent pages and directories. Their current
//! contracts are consolidated in `docs/specs/storage/00-README.md`.

pub mod arena;
pub mod count;
pub mod deletes;
pub mod engine;
pub mod format;
pub mod freezer;
pub mod gone;
pub mod grams;
pub mod graph_model;
pub mod graveyard;
pub mod held;
pub mod horizon;
pub mod hot;
pub mod image;
pub mod index;
pub mod key_encode;
pub mod key_set;
pub mod memory;
pub mod memory_engine;
pub mod mostly;
pub mod parent;
pub mod park;
pub mod persisted;
pub mod points;
pub mod round;
pub mod rows;
pub mod rows_mutate;
pub mod sealed;
pub mod sieve;
pub mod stats;
pub mod stripes;
pub mod system_table;
pub mod table_function;
pub mod table_scanner;
pub mod tally;
pub mod temper;
pub mod txn;
pub mod undo;
pub mod zone;
pub mod zones;

/// Compatibility path for extensions built against the original scanner module.
#[doc(hidden)]
pub use table_scanner as datasource;

pub use count::{Counting, Counts, Partial};
pub use deletes::{DeleteVector, Refusal, Write};
pub use engine::{PointLookup, RowStorage, RowStorageMut, TableResolver};
pub use freezer::{Encoder, Freezer, Pass};
pub use gone::Gone;
pub use grams::Grams;
pub use graveyard::{Cell, Graveyard, Seen};
pub use held::Held;
pub use horizon::{Horizons, Killed, Reads};
pub use hot::{HotStripe, Lane, Lease, PartColumn, Width};
pub use key_set::{KeyLog, KeySpec, encode_key_row, null_in, pg_text, row_of};
pub use memory::MemoryTable;
pub use mostly::{ReadGuard, ReadMostly, WriteGuard};
pub use parent::{Parent, Placement};
pub use park::Wait;
pub use points::{Order, Point, Reach, Spot, looks_up};
pub use rows::{CodedRows, Rows, StablePairCodes};
pub use sieve::{Blocked, Sieve};
pub use stripes::{Freeze, FrozenStripe, Inserter, Rid, Stripe, StripeDirectory, to_freeze};
pub use system_table::{SystemTableContext, SystemTableProvider};
pub use tally::{TALLY_VALUES, Tally};
pub use temper::{Costs, Picked, Rate, Temper, Turns};
pub use undo::{Collected, Heads, Row, SpillLimits, Spilled, UndoBuffer, UndoSpace};
pub use zone::{Probe, Range, Zone};

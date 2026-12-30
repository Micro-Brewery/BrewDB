//! Single-node shared runtime foundation (Layer 0).
//!
//! Provides `WorkerPool`, `MemoryManager` ([`MemoryWatermarks`]), S3-FIFO `BufferManager`
//! ([`FileId`], [`BlockId`], [`CachedBlockPin`]), `FileSystem` ([`OpenPurpose`], [`CachePolicy`]),
//! and `IoManager` while remaining strictly decoupled from `brew-vector`.

pub mod buffer_pin;
pub mod id;
pub mod io;
pub mod memory;

pub use buffer_pin::CachedBlockPin;
pub use id::{BlockId, FileId};
pub use io::{CachePolicy, OpenPurpose};
pub use memory::MemoryWatermarks;

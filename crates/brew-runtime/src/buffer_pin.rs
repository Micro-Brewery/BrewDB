//! Minimal read-only [`CachedBlockPin`] contract owned by `brew-runtime`.
//!
//! Exposes strictly `as_bytes(&self) -> &[u8]` (plus `AsRef<[u8]>` and automatic unpin on `Drop`)
//! with **zero dependency on `brew-vector`**. Common downstream crates (`brew-vortex` and
//! `brew-cellar`) bridge [`CachedBlockPin`] into `brew_vector::Buffer::Pinned`.

use std::fmt;
use std::sync::Arc;

use brew_common::BrewError;

/// Read-only handle pinning a block slice inside `brew-runtime::BufferManager`.
///
/// Dropping the pin triggers its unpin hook so `BufferManager` can decrement per-query
/// and block pin counts without exposing shard locks or eviction internals.
pub struct CachedBlockPin {
    backing: Arc<[u8]>,
    offset: usize,
    len: usize,
    on_drop: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl CachedBlockPin {
    /// Creates a pinned slice over `backing[offset..offset + len]` with an optional unpin hook.
    pub fn try_new(
        backing: Arc<[u8]>,
        offset: usize,
        len: usize,
        on_drop: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Result<Self, BrewError> {
        let end = offset.checked_add(len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "CachedBlockPin slice range overflow: offset={offset}, len={len}"
            ))
        })?;
        if end > backing.len() {
            return Err(BrewError::invalid_input(format!(
                "CachedBlockPin slice {offset}..{end} out of bounds for backing length {}",
                backing.len()
            )));
        }
        Ok(Self {
            backing,
            offset,
            len,
            on_drop,
        })
    }

    /// Convenience constructor pinning an entire immutable `Arc<[u8]>`.
    pub fn from_arc(backing: Arc<[u8]>, on_drop: Option<Arc<dyn Fn() + Send + Sync>>) -> Self {
        let len = backing.len();
        Self {
            backing,
            offset: 0,
            len,
            on_drop,
        }
    }

    /// Returns the pinned read-only byte slice at a stable address for the pin's lifetime.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.backing[self.offset..self.offset + self.len]
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl AsRef<[u8]> for CachedBlockPin {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl Drop for CachedBlockPin {
    fn drop(&mut self) {
        if let Some(hook) = self.on_drop.take() {
            hook();
        }
    }
}

impl fmt::Debug for CachedBlockPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedBlockPin")
            .field("offset", &self.offset)
            .field("len", &self.len)
            .finish()
    }
}

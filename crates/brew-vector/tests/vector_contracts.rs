//! Unit/contract tests for `brew-vector` relocated contracts (`BufferPin`, `ErasedBufferPin`, `validate_vector_chunk_size`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use brew_common::ErrorKind;
use brew_vector::{
    BufferPin, ErasedBufferPin, FASTLANES_BLOCK_ROWS, MAX_VECTOR_CHUNK_SIZE, MIN_VECTOR_CHUNK_SIZE,
    VECTOR_SIZE, validate_vector_chunk_size,
};

#[derive(Debug)]
struct TrackedPin {
    bytes: Vec<u8>,
    drops: Arc<AtomicUsize>,
}

impl Drop for TrackedPin {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

// SAFETY: `self.bytes` is immutable for the lifetime of `TrackedPin` and never reallocates.
unsafe impl BufferPin for TrackedPin {
    fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

#[test]
fn buffer_pin_and_erased_pin_soundness_and_drop_lifecycle() {
    let drops = Arc::new(AtomicUsize::new(0));
    let tracked = Arc::new(TrackedPin {
        bytes: b"hello brew-vector".to_vec(),
        drops: Arc::clone(&drops),
    });

    let erased = ErasedBufferPin::from_pin(tracked);
    assert_eq!(erased.as_bytes(), b"hello brew-vector");
    assert_eq!(erased.len(), 17);
    assert!(!erased.is_empty());
    assert_eq!(erased.owner_strong_count(), 1);

    let clone = erased.clone();
    assert_eq!(erased.owner_strong_count(), 2);
    assert_eq!(clone.as_bytes().as_ptr(), erased.as_bytes().as_ptr());

    drop(erased);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(clone);
    assert_eq!(drops.load(Ordering::SeqCst), 1);

    let arc_erased = ErasedBufferPin::from_arc_bytes(Arc::from(&b"abc"[..]));
    assert_eq!(arc_erased.as_bytes(), b"abc");
}

#[test]
fn vector_chunk_size_constants_and_validation() {
    assert_eq!(FASTLANES_BLOCK_ROWS, 1024);
    assert_eq!(MIN_VECTOR_CHUNK_SIZE, 1024);
    assert_eq!(MAX_VECTOR_CHUNK_SIZE, 65_536);
    assert_eq!(VECTOR_SIZE, 8192);

    assert_eq!(validate_vector_chunk_size(1024).unwrap(), 1024);
    assert_eq!(validate_vector_chunk_size(8192).unwrap(), 8192);
    assert_eq!(validate_vector_chunk_size(65_536).unwrap(), 65_536);

    for bad in [0, 512, 2000, 131_072] {
        assert_eq!(
            validate_vector_chunk_size(bad).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
}

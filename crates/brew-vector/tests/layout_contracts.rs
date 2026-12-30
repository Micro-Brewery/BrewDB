//! Unit and contract tests for `brew-vector` `PR-0.2a`:
//! constants, three-state `Buffer<T>` + `BufferPin`/`ErasedBufferPin`,
//! `Bitmap`/`Validity`/`Live<'l>`, dual-representation `Selection`, and 16B `StringView`.

use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::cmp::Ordering;
use std::fmt;
use std::mem::{align_of, size_of};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use brew_common::ErrorKind;
use brew_vector::{
    Bitmap, Buffer, BufferPin, CACHE_LINE_ALIGN, ErasedBufferPin, FASTLANES_BLOCK_ROWS, Live,
    MAX_VECTOR_CHUNK_SIZE, MIN_VECTOR_CHUNK_SIZE, PAGE_ALIGN, Selection, StringView, VECTOR_SIZE,
    Validity, validate_vector_chunk_size,
};

/// Test-only aligned heap pin implementing `unsafe trait BufferPin` with live drop tracking.
///
/// Kept strictly inside integration tests (never exported as public API).
struct TrackedAlignedPin {
    ptr: NonNull<u8>,
    len: usize,
    alignment: usize,
    active_pins: Arc<AtomicUsize>,
}

// SAFETY: `TrackedAlignedPin` exclusively owns its immutable aligned allocation and exposes only `&[u8]`.
unsafe impl Send for TrackedAlignedPin {}
unsafe impl Sync for TrackedAlignedPin {}

impl TrackedAlignedPin {
    fn new(data: &[u8], alignment: usize, active_pins: Arc<AtomicUsize>) -> Arc<Self> {
        assert!(alignment.is_power_of_two());
        let len = data.len();
        let ptr = if len == 0 {
            NonNull::new(std::ptr::without_provenance_mut::<u8>(alignment))
                .expect("alignment is non-zero")
        } else {
            let layout = Layout::from_size_align(len, alignment).expect("valid layout");
            // SAFETY: `layout.size() > 0`.
            let raw = unsafe { alloc(layout) };
            let Some(ptr) = NonNull::new(raw) else {
                handle_alloc_error(layout);
            };
            // SAFETY: `ptr` points to `len` writable, non-overlapping bytes.
            unsafe {
                std::ptr::copy_nonoverlapping(data.as_ptr(), ptr.as_ptr(), len);
            }
            ptr
        };
        active_pins.fetch_add(1, AtomicOrdering::SeqCst);
        Arc::new(Self {
            ptr,
            len,
            alignment,
            active_pins,
        })
    }
}

impl Drop for TrackedAlignedPin {
    fn drop(&mut self) {
        if self.len > 0 {
            // SAFETY: `Layout` matches the allocation created in `new`.
            let layout = unsafe { Layout::from_size_align_unchecked(self.len, self.alignment) };
            // SAFETY: `self.ptr` was allocated via `alloc(layout)`.
            unsafe { dealloc(self.ptr.as_ptr(), layout) };
        }
        self.active_pins.fetch_sub(1, AtomicOrdering::SeqCst);
    }
}

impl fmt::Debug for TrackedAlignedPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrackedAlignedPin")
            .field("len", &self.len)
            .field("alignment", &self.alignment)
            .finish()
    }
}

// SAFETY: `self.ptr` and `self.len` are immutable for the entire lifetime of `TrackedAlignedPin`.
unsafe impl BufferPin for TrackedAlignedPin {
    fn as_bytes(&self) -> &[u8] {
        // SAFETY: `self.ptr` is non-null, aligned to `self.alignment`, and valid for `self.len` immutable bytes.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

fn assert_send_sync_static<T: Send + Sync + 'static>() {}

#[test]
fn all_pr_0_2a_types_are_send_sync_static() {
    assert_send_sync_static::<ErasedBufferPin>();
    assert_send_sync_static::<Buffer<u8>>();
    assert_send_sync_static::<Buffer<i64>>();
    assert_send_sync_static::<Buffer<StringView>>();
    assert_send_sync_static::<Bitmap>();
    assert_send_sync_static::<Validity>();
    assert_send_sync_static::<Selection>();
    assert_send_sync_static::<StringView>();
}

#[test]
fn constants_align_with_fastlanes_and_validator() {
    assert_eq!(VECTOR_SIZE, 8192);
    assert_eq!(FASTLANES_BLOCK_ROWS, 1024);
    assert!(VECTOR_SIZE.is_multiple_of(FASTLANES_BLOCK_ROWS));
    assert_eq!(MIN_VECTOR_CHUNK_SIZE, 1024);
    assert_eq!(MAX_VECTOR_CHUNK_SIZE, 65_536);
    assert!(CACHE_LINE_ALIGN.is_power_of_two());
    assert!(PAGE_ALIGN.is_power_of_two());
    assert_eq!(validate_vector_chunk_size(VECTOR_SIZE).unwrap(), 8192);
    assert_eq!(validate_vector_chunk_size(65_536).unwrap(), 65_536);
    assert_eq!(
        validate_vector_chunk_size(1000).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn buffer_owned_shared_into_page_zero_copy_slice_and_cow() {
    let mut vec = Vec::with_capacity(16);
    vec.extend_from_slice(&[10i64, 20, 30, 40, 50]);
    let buf = Buffer::from_vec(vec);
    assert!(buf.is_owned());
    assert!(!buf.is_shared());
    assert!(!buf.is_pinned());
    assert_eq!(buf.len(), 5);
    assert_eq!(buf.byte_len(), 5 * size_of::<i64>());
    assert_eq!(buf.owned_bytes(), 16 * size_of::<i64>());
    assert_eq!(buf.shared_page_bytes(), 0);
    assert_eq!(buf.pinned_bytes(), 0);

    let orig_ptr = buf.as_slice().as_ptr();

    // Freeze Owned -> Shared with zero copy.
    let shared = buf.into_page();
    assert!(shared.is_shared());
    assert_eq!(shared.as_slice().as_ptr(), orig_ptr);
    assert_eq!(shared.owned_bytes(), 0);
    assert_eq!(shared.shared_page_bytes(), 16 * size_of::<i64>());
    assert_eq!(shared.pinned_bytes(), 0);
    assert_eq!(shared.shared_strong_count(), Some(1));

    // O(1) zero-copy slice increments Arc strong_count and shifts pointer directly.
    let sub = shared.slice(1, 3).unwrap();
    assert!(sub.is_shared());
    assert_eq!(sub.as_slice(), &[20, 30, 40]);
    assert_eq!(shared.shared_strong_count(), Some(2));
    assert_eq!(sub.shared_strong_count(), Some(2));
    // SAFETY: offset 1 is within the backing allocation.
    assert_eq!(sub.as_slice().as_ptr(), unsafe { orig_ptr.add(1) });

    // P2-3: zero-length slice of Shared releases backing Arc immediately!
    let empty_sub = shared.slice(2, 0).unwrap();
    assert!(empty_sub.is_empty());
    assert!(empty_sub.is_owned());
    assert_eq!(shared.shared_strong_count(), Some(2));

    // Out-of-bounds slice fails closed.
    assert_eq!(
        shared.slice(4, 2).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        shared.slice(usize::MAX, 1).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );

    // to_mut() when Shared has strong_count > 1 performs COW copy without mutating sibling.
    let mut sub_mut = sub.clone();
    sub_mut.to_mut()[0] = 999;
    assert!(sub_mut.is_owned());
    assert_eq!(sub_mut.as_slice(), &[999, 30, 40]);
    assert_eq!(shared.as_slice(), &[10, 20, 30, 40, 50]);
    drop(sub);

    // Now shared is unique (strong_count == 1, from == 0): to_mut() reclaims Vec zero-copy!
    assert_eq!(shared.shared_strong_count(), Some(1));
    let mut reclaimed = shared;
    let reclaimed_ptr = reclaimed.to_mut().as_ptr();
    assert!(reclaimed.is_owned());
    assert_eq!(reclaimed_ptr, orig_ptr);
}

#[test]
fn buffer_pinned_alignment_bounds_slice_zero_len_to_mut_and_detach_pin() {
    let active_pins = Arc::new(AtomicUsize::new(0));
    let values: [u64; 8] = [11, 22, 33, 44, 55, 66, 77, 88];
    let mut raw_bytes = Vec::with_capacity(values.len() * 8);
    for v in values {
        raw_bytes.extend_from_slice(&v.to_ne_bytes());
    }

    let pin = TrackedAlignedPin::new(&raw_bytes, PAGE_ALIGN, Arc::clone(&active_pins));
    assert_eq!(active_pins.load(AtomicOrdering::SeqCst), 1);

    // Unaligned byte_offset for u64 (align=8) must fail closed (even for len == 0).
    for bad_offset in [1usize, 2, 4, 7, 9] {
        assert_eq!(
            Buffer::<u64>::from_pin(Arc::clone(&pin), bad_offset, 2)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            Buffer::<u64>::from_pin(Arc::clone(&pin), bad_offset, 0)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
    }

    // Valid aligned len == 0 from_pin immediately drops the pin without pinning a cache block.
    let zero_from_pin = Buffer::<u64>::from_pin(Arc::clone(&pin), 8, 0).unwrap();
    assert!(zero_from_pin.is_empty());
    assert!(!zero_from_pin.is_pinned());
    assert_eq!(Arc::strong_count(&pin), 1);

    // Out-of-bounds length / overflow must fail closed.
    assert_eq!(
        Buffer::<u64>::from_pin(Arc::clone(&pin), 0, 9)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Buffer::<u64>::from_pin(Arc::clone(&pin), 56, 2)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Buffer::<u64>::from_pin(Arc::clone(&pin), 0, usize::MAX)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );

    // Valid aligned Pinned buffer.
    let pinned = Buffer::<u64>::from_pin(Arc::clone(&pin), 8, 6).unwrap();
    assert!(pinned.is_pinned());
    assert_eq!(pinned.as_slice(), &[22, 33, 44, 55, 66, 77]);
    assert_eq!(pinned.owned_bytes(), 0);
    assert_eq!(pinned.shared_page_bytes(), 0);
    assert_eq!(pinned.pinned_bytes(), 6 * size_of::<u64>());
    assert_eq!(pinned.pinned_backing_bytes(), 64);
    assert_eq!(pinned.pin_strong_count(), Some(2));

    // P2-3: slice(_, 0) on Pinned immediately releases the pin handle!
    let zero_slice = pinned.slice(3, 0).unwrap();
    assert!(zero_slice.is_empty());
    assert!(!zero_slice.is_pinned());
    assert_eq!(pinned.pin_strong_count(), Some(2));

    // O(1) non-empty slice of Pinned stays Pinned and shares the same owner.
    let sub = pinned.slice(2, 3).unwrap();
    assert!(sub.is_pinned());
    assert_eq!(sub.as_slice(), &[44, 55, 66]);
    assert_eq!(sub.pinned_bytes(), 3 * size_of::<u64>());
    assert_eq!(sub.pin_strong_count(), Some(3));

    // P2-6: to_mut() on Pinned copies to Owned and immediately decrements pin strong count!
    let mut cow_from_pin = sub.clone();
    assert_eq!(pinned.pin_strong_count(), Some(4));
    cow_from_pin.to_mut()[0] = 999;
    assert!(cow_from_pin.is_owned());
    assert_eq!(cow_from_pin.as_slice(), &[999, 55, 66]);
    assert_eq!(pinned.pin_strong_count(), Some(3));

    // detach_pin() returns an Owned copy with zero reference to pin.
    let detached = sub.detach_pin();
    assert!(detached.is_owned());
    assert!(!detached.is_pinned());
    assert_eq!(detached.as_slice(), &[44, 55, 66]);
    assert_eq!(detached.pinned_bytes(), 0);
    assert!(detached.owned_bytes() >= 3 * size_of::<u64>());

    // detach_pin_in_place() + dropping remaining pinned refs brings active_pins to 0!
    let mut pinned_in_place = pinned;
    pinned_in_place.detach_pin_in_place();
    assert!(pinned_in_place.is_owned());
    assert_eq!(pinned_in_place.as_slice(), &[22, 33, 44, 55, 66, 77]);

    drop(sub);
    drop(pin);
    assert_eq!(active_pins.load(AtomicOrdering::SeqCst), 0);
    assert_eq!(detached.as_slice(), &[44, 55, 66]);
}

#[test]
fn validity_three_states_collapse_zero_len_unaligned_bitmap_and_live_view() {
    #[cfg(target_pointer_width = "64")]
    assert!(size_of::<Live<'_>>() <= 32);

    // P2-4: len == 0 normalizes BOTH Mask and AllInvalid to canonical AllValid.
    assert_eq!(Validity::from_bools(&[]), Validity::AllValid);
    let mut zero_invalid = Validity::AllInvalid;
    zero_invalid.normalize(0);
    assert_eq!(zero_invalid, Validity::AllValid);
    assert_eq!(
        Validity::AllInvalid.slice(0, 0, 10).unwrap(),
        Validity::AllValid
    );

    // Exact word boundaries: len == 64 and len == 128.
    assert_eq!(Validity::from_bools(&[true; 64]), Validity::AllValid);
    assert_eq!(Validity::from_bools(&[false; 64]), Validity::AllInvalid);
    assert_eq!(Validity::from_bools(&[true; 128]), Validity::AllValid);
    assert_eq!(Validity::from_bools(&[false; 128]), Validity::AllInvalid);

    // Non-zero bit_offset (1, 63, 64, 65) with dirty trailing bits in backing Buffer<u64>.
    let raw_words = Buffer::from_vec(vec![
        0xFFFF_FFFF_FFFF_FFFFu64,
        0xAAAA_AAAA_AAAA_AAAAu64,
        u64::MAX,
    ]);
    for bit_offset in [1usize, 63, 64, 65] {
        let len = 67;
        let bm = Bitmap::from_buffer(raw_words.clone(), bit_offset, len).unwrap();
        let expected_bools: Vec<bool> = (0..len)
            .map(|i| {
                let pos = bit_offset + i;
                ((raw_words.as_slice()[pos / 64] >> (pos % 64)) & 1) != 0
            })
            .collect();
        let expected_canonical = Bitmap::from_bools(&expected_bools);
        assert_eq!(bm, expected_canonical);
        assert_eq!(bm.count_ones(), expected_canonical.count_ones());
        assert_eq!(bm.count_zeros(), expected_canonical.count_zeros());

        let v = Validity::Mask(bm.clone());
        let live_indices: Vec<usize> = v.live().iter_valid_indices(len).collect();
        let expected_indices: Vec<usize> = expected_bools
            .iter()
            .enumerate()
            .filter_map(|(i, &b)| b.then_some(i))
            .collect();
        assert_eq!(live_indices, expected_indices);

        // Both-sides non-zero bit_offset `and()`.
        let bm2 = Bitmap::from_buffer(raw_words.clone(), bit_offset + 3, len).unwrap();
        let anded = bm.and(&bm2).unwrap();
        let expected_and: Vec<bool> = (0..len)
            .map(|i| bm.get(i).unwrap() && bm2.get(i).unwrap())
            .collect();
        assert_eq!(anded, Bitmap::from_bools(&expected_and));
    }

    // eq_for_len handles unnormalized Mask after Validity::set.
    let mut v_mut = Validity::AllValid;
    v_mut.set(64, 100, false).unwrap();
    v_mut.set(64, 100, true).unwrap();
    assert!(v_mut.eq_for_len(&Validity::AllValid, 100));
    v_mut.normalize(100);
    assert_eq!(v_mut, Validity::AllValid);
}

#[test]
fn selection_zero_index_allocation_partial_eq_mixed_and_slice() {
    let rows = VECTOR_SIZE;
    let word_count = Bitmap::word_count(rows);

    let mask1: Box<[u64]> = vec![0x5555_5555_5555_5555u64; word_count].into_boxed_slice();
    let mask2: Box<[u64]> = vec![1u64; word_count].into_boxed_slice();

    let s1 = Selection::from_mask(rows, mask1, rows / 2).unwrap();
    let s2 = Selection::from_mask_auto(rows, mask2).unwrap();
    assert!(!s1.has_materialized_indices());
    assert!(!s2.has_materialized_indices());

    // Mask-level AND stays completely unmaterialized.
    let combined = s1.and(&s2).unwrap();
    assert_eq!(combined.kept(), word_count);
    assert!(!combined.has_materialized_indices());

    // P2-2: Comparing a mask-backed Selection with an indices-backed Selection MUST NOT
    // materialize the mask-backed Selection's OnceLock!
    let expected_indices: Vec<u32> = (0..word_count).map(|w| (w * 64) as u32).collect();
    let idx_sel = Selection::from_indices(rows, expected_indices).unwrap();
    assert_eq!(combined, idx_sel);
    assert_eq!(idx_sel, combined);
    assert!(!combined.has_materialized_indices());

    // Also test empty mask vs empty indices equality without materialization.
    let zero_mask = Selection::from_mask_auto(64, vec![0u64].into_boxed_slice()).unwrap();
    let zero_idx = Selection::empty(64).unwrap();
    assert_eq!(zero_mask, zero_idx);
    assert!(!zero_mask.has_materialized_indices());

    // Mixed Selection::and branches: (Mask, Indices) and (Indices, Indices).
    let idx_subset = Selection::from_indices(rows, vec![0, 1, 64, 65, 128]).unwrap();
    let mask_and_idx = combined.and(&idx_subset).unwrap();
    assert_eq!(mask_and_idx.as_indices(), &[0, 64, 128]);
    let idx_and_mask = idx_subset.and(&combined).unwrap();
    assert_eq!(idx_and_mask.as_indices(), &[0, 64, 128]);
    let idx_other = Selection::from_indices(rows, vec![1, 64, 256]).unwrap();
    assert_eq!(idx_subset.and(&idx_other).unwrap().as_indices(), &[1, 64]);

    // Non-64-aligned mask slicing (offsets 1, 63, 65) and indices-backed slicing.
    for offset in [1usize, 63, 65] {
        let len = 130;
        let ms = combined.slice(offset, len).unwrap();
        assert!(!ms.has_materialized_indices());
        let is = idx_sel.slice(offset, len).unwrap();
        assert_eq!(ms, is);
        assert!(!ms.has_materialized_indices());
        assert_eq!(ms.as_indices(), is.as_indices());
    }

    // Validation rejections.
    assert_eq!(
        Selection::from_mask_auto(65, vec![u64::MAX, u64::MAX].into_boxed_slice())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Selection::from_mask(64, vec![0b1010u64].into_boxed_slice(), 3)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Selection::from_indices(10, vec![10]).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Selection::from_indices(10, vec![2, 2]).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Selection::from_indices(10, vec![5, 3]).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn string_view_16_bytes_prefix_consistency_embedded_nul_utf8_and_pinned_padding() {
    assert_eq!(size_of::<StringView>(), 16);
    assert_eq!(align_of::<StringView>(), 8);

    let long_4k = vec![b'z'; 4096];
    let corpus: Vec<&[u8]> = vec![
        b"",
        b"\0",
        b"\0\0",
        b"\0a",
        b"a",
        b"a\0",
        b"a\0\0",
        b"a\0\x01",
        b"a\0b",
        b"abc",
        b"abcd",
        b"abcde",
        b"12345678901",
        b"123456789012",
        b"1234567890123",
        b"1234567890123456",
        b"a\0\0\0\0\0\0\0\0\0\0\0\0",
        b"a\0\0\0xxxxxxxxx",
        b"a\0xxxxxxxxxxx",
        b"abxxxxxxxxxxx",
        &[0x80, 0xFF],
        &[0x80, 0xFF, 0x00],
        &[0xFF; 12],
        &[0xFF; 13],
        &long_4k,
    ];

    let mut arena = Vec::new();
    let views: Vec<StringView> = corpus
        .iter()
        .map(|bytes| StringView::from_bytes_with_arena(bytes, &mut arena).unwrap())
        .collect();

    for (&raw, view) in corpus.iter().zip(views.iter()) {
        assert_eq!(view.len(), raw.len());
        assert_eq!(view.is_inline(), raw.len() <= 12);
        view.validate_against_arena(&arena).unwrap();
        assert_eq!(view.as_bytes(&arena).unwrap(), raw);
    }

    for (i, (&raw_a, view_a)) in corpus.iter().zip(views.iter()).enumerate() {
        for (j, (&raw_b, view_b)) in corpus.iter().zip(views.iter()).enumerate() {
            let expected = raw_a.cmp(raw_b);
            if let (Some(ka), Some(kb)) = (view_a.inline_key(), view_b.inline_key()) {
                assert_eq!(ka.cmp(&kb), expected, "inline_key mismatch ({i} vs {j})");
            }
            if let Some(known) = view_a.known_order(view_b) {
                assert_eq!(known, expected, "known_order mismatch ({i} vs {j})");
            }
            assert_eq!(
                view_a.cmp_bytes(view_b, &arena, &arena).unwrap(),
                expected,
                "cmp_bytes mismatch ({i} vs {j})"
            );
        }
    }

    // P0-4 regression: mismatched outlined prefix MUST fail closed with Corruption!
    let arena_bytes = b"aaaa_long_string_value";
    let bad_prefix =
        StringView::new_outlined_from_parts(arena_bytes.len() as u32, *b"zzzz", 0).unwrap();
    assert_eq!(
        bad_prefix
            .validate_against_arena(arena_bytes)
            .unwrap_err()
            .kind(),
        ErrorKind::Corruption
    );

    // P2-6 regression: invalid UTF-8 rejected by as_str().
    let bad_utf8 = StringView::new_inline(&[0xFF, 0xFE, 0x80]).unwrap();
    assert_eq!(bad_utf8.as_str(&[]).unwrap_err().kind(), ErrorKind::Type);

    // P2-6 regression: Pinned raw StringView with non-zero inline trailing padding rejected!
    let active_pins = Arc::new(AtomicUsize::new(0));
    let mut bad_raw = [0u8; 16];
    bad_raw[0..4].copy_from_slice(&3u32.to_ne_bytes()); // length = 3 (inline)
    bad_raw[4..7].copy_from_slice(b"abc");
    bad_raw[15] = 0x42; // illegal non-zero trailing padding byte
    let pin = TrackedAlignedPin::new(&bad_raw, 8, active_pins);
    let pinned_views = Buffer::<StringView>::from_pin(pin, 0, 1).unwrap();
    assert_eq!(
        pinned_views.as_slice()[0]
            .validate_against_arena(&[])
            .unwrap_err()
            .kind(),
        ErrorKind::Corruption
    );

    // Zero-arena-read prefix rejection & > 4 GiB arena_offset support.
    let a = StringView::new_outlined(b"alpha_long_string_value", 0).unwrap();
    let b = StringView::new_outlined(b"beta__long_string_value", 100).unwrap();
    assert_eq!(a.known_order(&b), Some(Ordering::Less));
    assert_eq!(a.cmp_bytes(&b, &[], &[]).unwrap(), Ordering::Less);

    let huge_offset: u64 = (1u64 << 32) + 0x1234_5678;
    let huge_view = StringView::new_outlined(b"beyond_four_gigabytes!", huge_offset).unwrap();
    assert_eq!(huge_view.arena_offset(), Some(huge_offset));
    assert_eq!(
        huge_view.validate_bounds(1024).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

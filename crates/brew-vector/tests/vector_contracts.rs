//! Comprehensive unit and contract tests for `brew-vector` `PR-0.2b`, Route B `Chunk`,
//! and all P0 / P1 / P2 regression invariants.

use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::mem::{align_of, size_of};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use brew_common::{ErrorKind, Field, LogicalType, Schema, StructField};
use brew_vector::{
    BitPackLayout, Bitmap, Buffer, BufferPin, Chunk, Data, DictCodes, DictId, DictIdentity,
    ErasedBufferPin, FASTLANES_BLOCK_ROWS, Form, FormKind, FsstSymbolTable, Interval, ListOffsets,
    MAX_VECTOR_CHUNK_SIZE, MIN_VECTOR_CHUNK_SIZE, PAGE_ALIGN, ScalarValue, Selection,
    SequenceValue, SharedDictValuesId, StringView, VECTOR_SIZE, Validity, Vector,
    fastlanes_u64_lane_and_step, pack_fastlanes_1024_block, rle_run_index_for_row,
    unpack_bit_packed_row, validate_vector_chunk_size,
};

struct TrackedAlignedPin {
    ptr: NonNull<u8>,
    len: usize,
    alignment: usize,
    active: Arc<AtomicUsize>,
}

// SAFETY: `TrackedAlignedPin` exclusively owns its immutable aligned allocation.
unsafe impl Send for TrackedAlignedPin {}
unsafe impl Sync for TrackedAlignedPin {}

impl TrackedAlignedPin {
    fn new(bytes: &[u8], active: Arc<AtomicUsize>) -> Arc<Self> {
        let len = bytes.len();
        let alignment = PAGE_ALIGN;
        let ptr = if len == 0 {
            NonNull::new(std::ptr::without_provenance_mut::<u8>(alignment)).unwrap()
        } else {
            let layout = Layout::from_size_align(len, alignment).unwrap();
            // SAFETY: `len > 0`.
            let raw = unsafe { alloc(layout) };
            let Some(ptr) = NonNull::new(raw) else {
                handle_alloc_error(layout);
            };
            // SAFETY: `ptr` points to `len` writable bytes.
            unsafe {
                std::ptr::copy_nonoverlapping(bytes.as_ptr(), ptr.as_ptr(), len);
            }
            ptr
        };
        active.fetch_add(1, AtomicOrdering::SeqCst);
        Arc::new(Self {
            ptr,
            len,
            alignment,
            active,
        })
    }
}

impl Drop for TrackedAlignedPin {
    fn drop(&mut self) {
        if self.len > 0 {
            // SAFETY: matches layout allocated in `new`.
            let layout = unsafe { Layout::from_size_align_unchecked(self.len, self.alignment) };
            // SAFETY: `self.ptr` was allocated via `alloc(layout)`.
            unsafe { dealloc(self.ptr.as_ptr(), layout) };
        }
        self.active.fetch_sub(1, AtomicOrdering::SeqCst);
    }
}

impl fmt::Debug for TrackedAlignedPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrackedAlignedPin")
            .field("len", &self.len)
            .finish()
    }
}

// SAFETY: immutable aligned slice at fixed address until dropped.
unsafe impl BufferPin for TrackedAlignedPin {
    fn as_bytes(&self) -> &[u8] {
        // SAFETY: `self.ptr` is non-null, aligned, and valid for `self.len` immutable bytes.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

fn assert_send_sync_static<T: Send + Sync + 'static>() {}

fn build_string_view_vec(strings: &[&[u8]]) -> (Buffer<StringView>, Buffer<u8>) {
    let mut arena = Vec::new();
    let mut views = Vec::with_capacity(strings.len());
    for s in strings {
        views.push(StringView::from_bytes_with_arena(s, &mut arena).unwrap());
    }
    (Buffer::from_vec(views), Buffer::from_vec(arena))
}

#[test]
fn buffer_pin_and_erased_pin_soundness_and_drop_lifecycle() {
    let active = Arc::new(AtomicUsize::new(0));
    let tracked = TrackedAlignedPin::new(b"hello brew-vector", Arc::clone(&active));
    assert_eq!(active.load(AtomicOrdering::SeqCst), 1);

    let erased = ErasedBufferPin::from_pin(tracked);
    assert_eq!(erased.as_bytes(), b"hello brew-vector");
    assert_eq!(erased.len(), 17);
    assert!(!erased.is_empty());
    assert_eq!(erased.owner_strong_count(), 1);

    let clone = erased.clone();
    assert_eq!(erased.owner_strong_count(), 2);
    assert_eq!(clone.as_bytes().as_ptr(), erased.as_bytes().as_ptr());

    drop(erased);
    assert_eq!(active.load(AtomicOrdering::SeqCst), 1);
    drop(clone);
    assert_eq!(active.load(AtomicOrdering::SeqCst), 0);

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

#[test]
fn all_pr_0_2b_types_are_send_sync_static_and_form_has_11_variants() {
    assert_send_sync_static::<Interval>();
    assert_send_sync_static::<ScalarValue>();
    assert_send_sync_static::<FsstSymbolTable>();
    assert_send_sync_static::<SharedDictValuesId>();
    assert_send_sync_static::<DictIdentity>();
    assert_send_sync_static::<DictCodes>();
    assert_send_sync_static::<ListOffsets>();
    assert_send_sync_static::<Data>();
    assert_send_sync_static::<BitPackLayout>();
    assert_send_sync_static::<Form>();
    assert_send_sync_static::<FormKind>();
    assert_send_sync_static::<SequenceValue>();
    assert_send_sync_static::<Vector>();
    assert_send_sync_static::<Chunk>();

    assert_eq!(FormKind::ALL.len(), 11);
    assert_eq!(size_of::<Interval>(), 16);
    assert_eq!(align_of::<Interval>(), 8);
}

#[test]
fn form_1_flat_physical_reuse_null_invariant_interval_and_no_duplicate_nested() {
    // Date32 reuses Data::Int32; Timestamp reuses Data::Int64; Interval uses structured Data::Interval.
    let dates = Vector::from_flat(
        LogicalType::Date32,
        Validity::AllValid,
        Data::Int32(Buffer::from_vec(vec![19_000, 19_001, 19_002, 19_003]).into_page()),
    )
    .unwrap();
    assert_eq!(dates.form_kind(), FormKind::Flat);
    let sliced = dates.slice(1, 2).unwrap();
    if let Form::Flat(Data::Int32(buf)) = sliced.form() {
        assert_eq!(buf.as_slice(), &[19_001, 19_002]);
        assert!(buf.is_shared());
    } else {
        panic!("expected Flat(Data::Int32)");
    }

    let intervals = Vector::from_flat(
        LogicalType::Interval,
        Validity::AllValid,
        Data::Interval(Buffer::from_vec(vec![
            Interval::new(1, 2, 3_000),
            Interval::new(-1, 0, -500),
        ])),
    )
    .unwrap();
    assert_eq!(intervals.len(), 2);

    let bools = Vector::from_flat(
        LogicalType::Bool,
        Validity::AllValid,
        Data::Bool(Bitmap::from_bools(&[true, false, true, true])),
    )
    .unwrap();
    let bool_slice = bools.slice(1, 3).unwrap();
    if let Form::Flat(Data::Bool(bm)) = bool_slice.form() {
        assert_eq!(bm.len(), 3);
        assert_eq!(bm.count_ones(), 2);
    } else {
        panic!("expected Flat(Data::Bool)");
    }

    // P0-3: LogicalType::Null with len > 0 MUST require Validity::AllInvalid!
    let valid_nulls =
        Vector::from_flat(LogicalType::Null, Validity::AllInvalid, Data::Null(5)).unwrap();
    assert_eq!(valid_nulls.null_count(), 5);
    assert_eq!(
        Vector::from_flat(LogicalType::Null, Validity::AllValid, Data::Null(5))
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Vector::from_flat(
            LogicalType::Null,
            Validity::from_bools(&[false, true, false]),
            Data::Null(3),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );

    // P1-3: Utf8/Binary/List/Struct cannot use Form::Flat (single canonical Form enforced).
    assert_eq!(
        Vector::from_flat(
            LogicalType::Utf8,
            Validity::AllValid,
            Data::Int8(Buffer::from_vec(vec![1, 2])),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::Type
    );

    // P1-4: Large chunks up to MAX_VECTOR_CHUNK_SIZE (65_536) are accepted by default,
    // while MAX_VECTOR_CHUNK_SIZE + 1 fails closed.
    let big_16k = Vector::from_flat(
        LogicalType::Int32,
        Validity::AllValid,
        Data::Int32(Buffer::from_vec(vec![7i32; 16_384])),
    )
    .unwrap();
    assert_eq!(big_16k.len(), 16_384);

    let max_64k = Vector::from_flat(
        LogicalType::Int32,
        Validity::AllValid,
        Data::Int32(Buffer::from_vec(vec![7i32; MAX_VECTOR_CHUNK_SIZE])),
    )
    .unwrap();
    assert_eq!(max_64k.len(), MAX_VECTOR_CHUNK_SIZE);

    assert_eq!(
        Vector::from_flat(
            LogicalType::Int32,
            Validity::AllValid,
            Data::Int32(Buffer::from_vec(vec![0i32; MAX_VECTOR_CHUNK_SIZE + 1])),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn form_2_constant_scalar_p0_7_p1_6_p1_7_and_form_3_sequence() {
    // Form::Constant strict validity (P1-6): non-null scalar must be AllValid, null must be AllInvalid.
    let c = Vector::new_constant(ScalarValue::Int64(42), 100).unwrap();
    assert_eq!(c.form_kind(), FormKind::Constant);
    assert_eq!(c.valid_count(), 100);

    let c_null = Vector::new_constant(ScalarValue::Null(LogicalType::Utf8), 10).unwrap();
    assert_eq!(c_null.validity(), &Validity::AllInvalid);
    assert_eq!(c_null.slice(0, 0).unwrap().validity(), &Validity::AllValid);

    // Reject non-null scalar paired with Mask or AllInvalid.
    assert_eq!(
        Vector::new(
            LogicalType::Int64,
            4,
            Validity::from_bools(&[true, false, true, true]),
            Form::Constant(ScalarValue::Int64(42)),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Vector::new(
            LogicalType::Int64,
            4,
            Validity::AllInvalid,
            Form::Constant(ScalarValue::Int64(42)),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );

    // P0-7: Decimal128 precision overflow rejected on ScalarValue::validate().
    assert_eq!(
        ScalarValue::Decimal128 {
            value: 100,
            precision: 2,
            scale: 0,
        }
        .validate()
        .unwrap_err()
        .kind(),
        ErrorKind::Type
    );
    assert_eq!(
        ScalarValue::Decimal128 {
            value: i128::MAX,
            precision: 38,
            scale: 0,
        }
        .validate()
        .unwrap_err()
        .kind(),
        ErrorKind::Type
    );
    assert_eq!(
        ScalarValue::Decimal128 {
            value: i128::MIN,
            precision: 38,
            scale: 0,
        }
        .validate()
        .unwrap_err()
        .kind(),
        ErrorKind::Type
    );
    assert!(
        ScalarValue::Decimal128 {
            value: 99,
            precision: 2,
            scale: 0,
        }
        .validate()
        .is_ok()
    );
    assert_eq!(
        ScalarValue::FixedSizeBinary(vec![])
            .validate()
            .unwrap_err()
            .kind(),
        ErrorKind::Type
    );

    // P1-7: Deterministic logical Eq / Hash / Ord on ScalarValue (-0.0 == +0.0, NaN == NaN).
    let neg_zero = ScalarValue::Float64(-0.0);
    let pos_zero = ScalarValue::Float64(0.0);
    let nan1 = ScalarValue::Float64(f64::NAN);
    let nan2 = ScalarValue::Float64(f64::from_bits(0x7FF8_0000_0000_1234));
    assert_eq!(neg_zero, pos_zero);
    assert_eq!(nan1, nan2);
    assert_eq!(neg_zero.logical_cmp(&pos_zero), Some(Ordering::Equal));
    assert_eq!(nan1.logical_cmp(&nan2), Some(Ordering::Equal));
    assert_eq!(
        ScalarValue::Float64(f64::INFINITY).logical_cmp(&nan1),
        Some(Ordering::Less)
    );

    let hash_of = |v: &ScalarValue| {
        let mut h = DefaultHasher::new();
        v.hash(&mut h);
        h.finish()
    };
    assert_eq!(hash_of(&neg_zero), hash_of(&pos_zero));
    assert_eq!(hash_of(&nan1), hash_of(&nan2));

    let mut set = HashSet::new();
    set.insert(neg_zero);
    set.insert(pos_zero);
    set.insert(nan1);
    set.insert(nan2);
    assert_eq!(set.len(), 2);

    // Form::Sequence (P1-6: Decimal128 precision bounds enforced).
    let dec_seq_ok = Vector::new_sequence(
        LogicalType::Decimal128 {
            precision: 2,
            scale: 0,
        },
        10,
        Validity::AllValid,
        SequenceValue::I128(90),
        SequenceValue::I128(1),
    )
    .unwrap();
    assert_eq!(dec_seq_ok.len(), 10);

    let dec_seq_overflow = Vector::new_sequence(
        LogicalType::Decimal128 {
            precision: 2,
            scale: 0,
        },
        11,
        Validity::AllValid,
        SequenceValue::I128(90),
        SequenceValue::I128(1),
    )
    .unwrap_err();
    assert_eq!(dec_seq_overflow.kind(), ErrorKind::Type);
}

#[test]
fn p0_2_single_authority_validity_for_dictionary_gathered_and_rle() {
    let schema_not_null = Schema::new(vec![Field::non_null("col", LogicalType::Utf8)]);

    // 1. Form::Dictionary with a NULL entry at dict_values[1].
    let (v, a) = build_string_view_vec(&[b"ok", b"unused"]);
    let dict_with_null = Arc::new(
        Vector::new_string_view(
            LogicalType::Utf8,
            v,
            a,
            Validity::from_bools(&[true, false]),
        )
        .unwrap(),
    );

    // Valid row referencing dict_values[1] (NULL) MUST fail closed!
    let bad_dict = Vector::new_dictionary(
        DictCodes::UInt16(Buffer::from_vec(vec![0u16, 1])),
        Arc::clone(&dict_with_null),
        Validity::AllValid,
        true,
        DictIdentity::local(1),
    )
    .unwrap_err();
    assert_eq!(bad_dict.kind(), ErrorKind::InvalidInput);

    // When outer validity marks row 1 as NULL, construction succeeds AND null_count() == 1,
    // so Chunk::validate_against(&schema_not_null) catches the NOT NULL violation!
    let good_dict = Vector::new_dictionary(
        DictCodes::UInt16(Buffer::from_vec(vec![0u16, 1])),
        Arc::clone(&dict_with_null),
        Validity::from_bools(&[true, false]),
        true,
        DictIdentity::local(2),
    )
    .unwrap();
    assert_eq!(good_dict.null_count(), 1);
    let dict_chunk = Chunk::new(2, vec![good_dict]).unwrap();
    assert_eq!(
        dict_chunk
            .validate_against(&schema_not_null)
            .unwrap_err()
            .kind(),
        ErrorKind::ConstraintViolation
    );

    // 2. Form::Gathered with a NULL row in `source`.
    let bad_gathered = Vector::new_gathered(
        Buffer::from_vec(vec![0u32, 1]),
        Arc::clone(&dict_with_null),
        Validity::AllValid,
    )
    .unwrap_err();
    assert_eq!(bad_gathered.kind(), ErrorKind::InvalidInput);

    let good_gathered = Vector::new_gathered(
        Buffer::from_vec(vec![0u32, 1]),
        Arc::clone(&dict_with_null),
        Validity::from_bools(&[true, false]),
    )
    .unwrap();
    assert_eq!(good_gathered.null_count(), 1);
    let gathered_chunk = Chunk::new(2, vec![good_gathered]).unwrap();
    assert_eq!(
        gathered_chunk
            .validate_against(&schema_not_null)
            .unwrap_err()
            .kind(),
        ErrorKind::ConstraintViolation
    );

    // 3. Form::Rle with a NULL run at run 1 (rows 3..5).
    let rle_vals = Vector::from_flat(
        LogicalType::Int32,
        Validity::from_bools(&[true, false, true]),
        Data::Int32(Buffer::from_vec(vec![10, 0, 30])),
    )
    .unwrap();
    // AllValid over a NULL run MUST fail closed!
    let bad_rle = Vector::new_rle(
        rle_vals.clone(),
        Buffer::from_vec(vec![3u32, 5, 8]),
        Validity::AllValid,
    )
    .unwrap_err();
    assert_eq!(bad_rle.kind(), ErrorKind::InvalidInput);

    // Mask matching the NULL run succeeds and reports exact null_count == 2!
    let rle_mask = Validity::from_bools(&[true, true, true, false, false, true, true, true]);
    let good_rle = Vector::new_rle(rle_vals, Buffer::from_vec(vec![3u32, 5, 8]), rle_mask).unwrap();
    assert_eq!(good_rle.null_count(), 2);
    let schema_i32_nn = Schema::new(vec![Field::non_null("x", LogicalType::Int32)]);
    assert_eq!(
        Chunk::new(8, vec![good_rle])
            .unwrap()
            .validate_against(&schema_i32_nn)
            .unwrap_err()
            .kind(),
        ErrorKind::ConstraintViolation
    );
}

#[test]
fn p0_5_and_p1_5_bit_packed_range_bounds_linear_and_fastlanes_1024_roundtrip() {
    // 1. P0-5 range validation negative cases:
    // Negative base for UInt8 rejected.
    assert_eq!(
        Vector::new_bit_packed(
            LogicalType::UInt8,
            4,
            Validity::AllValid,
            -100,
            4,
            BitPackLayout::Linear,
            Buffer::from_vec(vec![0u64]),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );
    // base = i128::MAX overflow rejected.
    assert_eq!(
        Vector::new_bit_packed(
            LogicalType::Int128,
            4,
            Validity::AllValid,
            i128::MAX,
            8,
            BitPackLayout::Linear,
            Buffer::from_vec(vec![0u64]),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );
    // base + max_delta exceeding Int8::MAX (120 + 15 = 135 > 127) rejected.
    assert_eq!(
        Vector::new_bit_packed(
            LogicalType::Int8,
            4,
            Validity::AllValid,
            120,
            4,
            BitPackLayout::Linear,
            Buffer::from_vec(vec![0u64]),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );
    // Decimal128(2, 0) range overflow (90 + 15 = 105 > 99) rejected.
    assert_eq!(
        Vector::new_bit_packed(
            LogicalType::Decimal128 {
                precision: 2,
                scale: 0,
            },
            4,
            Validity::AllValid,
            90,
            4,
            BitPackLayout::Linear,
            Buffer::from_vec(vec![0u64]),
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );

    // 2. Boundary widths: bit_width == 0 and bit_width == 64 (UInt64 base=0 and Int64 base=i64::MIN).
    let bw0 = Vector::new_bit_packed(
        LogicalType::Int32,
        10,
        Validity::AllValid,
        42,
        0,
        BitPackLayout::Linear,
        Buffer::empty(),
    )
    .unwrap();
    if let Form::BitPacked {
        base,
        bit_width,
        layout,
        row_offset,
        packed,
    } = bw0.form()
    {
        assert_eq!(
            unpack_bit_packed_row(
                *base,
                *bit_width,
                *layout,
                *row_offset,
                packed.as_slice(),
                7
            ),
            Some(42)
        );
    }

    let bw64_i64 = Vector::new_bit_packed(
        LogicalType::Int64,
        2,
        Validity::AllValid,
        i128::from(i64::MIN),
        64,
        BitPackLayout::Linear,
        Buffer::from_vec(vec![0u64, u64::MAX]),
    )
    .unwrap();
    if let Form::BitPacked {
        base,
        bit_width,
        layout,
        row_offset,
        packed,
    } = bw64_i64.form()
    {
        assert_eq!(
            unpack_bit_packed_row(
                *base,
                *bit_width,
                *layout,
                *row_offset,
                packed.as_slice(),
                0
            ),
            Some(i128::from(i64::MIN))
        );
        assert_eq!(
            unpack_bit_packed_row(
                *base,
                *bit_width,
                *layout,
                *row_offset,
                packed.as_slice(),
                1
            ),
            Some(i128::from(i64::MAX))
        );
    }

    // 3. P1-5: FastLanes1024 exact bijection & full 1024-row pack/unpack + slice roundtrip!
    let mut seen_lane_step = HashSet::new();
    for logical in 0..FASTLANES_BLOCK_ROWS {
        let pair = fastlanes_u64_lane_and_step(logical);
        assert!(pair.0 < 16 && pair.1 < 64);
        assert!(seen_lane_step.insert(pair), "duplicate FastLanes mapping");
    }
    assert_eq!(seen_lane_step.len(), FASTLANES_BLOCK_ROWS);

    let bit_width = 13u8; // crosses 64-bit word boundaries inside every lane!
    let base: i128 = -5000;
    let deltas: Vec<u64> = (0..FASTLANES_BLOCK_ROWS)
        .map(|i| ((i as u64 * 17) + 3) & ((1u64 << bit_width) - 1))
        .collect();
    let fl_words = pack_fastlanes_1024_block(&deltas, bit_width).unwrap();
    assert_eq!(fl_words.len(), 16 * (bit_width as usize));

    let fl_vec = Vector::new_bit_packed(
        LogicalType::Int64,
        FASTLANES_BLOCK_ROWS,
        Validity::AllValid,
        base,
        bit_width,
        BitPackLayout::FastLanes1024,
        Buffer::from_vec(fl_words).into_page(),
    )
    .unwrap();
    let fl_slice = fl_vec.slice(333, 250).unwrap();
    if let Form::BitPacked {
        base: b,
        bit_width: bw,
        layout,
        row_offset,
        packed,
    } = fl_slice.form()
    {
        assert_eq!(*layout, BitPackLayout::FastLanes1024);
        for local in 0..250usize {
            let orig = 333 + local;
            let expected = base + i128::from(deltas[orig]);
            assert_eq!(
                unpack_bit_packed_row(*b, *bw, *layout, *row_offset, packed.as_slice(), local),
                Some(expected)
            );
        }
    } else {
        panic!("expected BitPacked(FastLanes1024)");
    }
}

#[test]
fn p0_6_rle_runs_laid_out_consistency_validation() {
    let run_vals = Vector::from_flat(
        LogicalType::Int32,
        Validity::AllValid,
        Data::Int32(Buffer::from_vec(vec![10, 20, 30])),
    )
    .unwrap();
    let run_ends = Buffer::from_vec(vec![3u32, 5, 10]);

    // Forged runs_laid_out ([0; 10] instead of [0,0,0,1,1,2,2,2,2,2]) MUST fail closed!
    let forged_rle = Vector::new(
        LogicalType::Int32,
        10,
        Validity::AllValid,
        Form::Rle {
            values: Box::new(run_vals.clone()),
            run_ends: run_ends.clone(),
            row_offset: 0,
            runs_laid_out: Some(Buffer::from_vec(vec![0u32; 10])),
        },
    )
    .unwrap_err();
    assert_eq!(forged_rle.kind(), ErrorKind::InvalidInput);

    // Accurate runs_laid_out succeeds and slices cleanly.
    let valid_laid_out = Buffer::from_vec(vec![0u32, 0, 0, 1, 1, 2, 2, 2, 2, 2]).into_page();
    let rle = Vector::new(
        LogicalType::Int32,
        10,
        Validity::AllValid,
        Form::Rle {
            values: Box::new(run_vals),
            run_ends,
            row_offset: 0,
            runs_laid_out: Some(valid_laid_out),
        },
    )
    .unwrap();
    let sliced = rle.slice(2, 5).unwrap();
    if let Form::Rle {
        run_ends,
        row_offset,
        runs_laid_out: Some(laid),
        ..
    } = sliced.form()
    {
        assert_eq!(laid.as_slice(), &[0, 1, 1, 2, 2]);
        for (i, &r) in laid.as_slice().iter().enumerate() {
            assert_eq!(
                rle_run_index_for_row(run_ends.as_slice(), *row_offset, i),
                Some(r as usize)
            );
        }
    } else {
        panic!("expected Rle with runs_laid_out");
    }
}

#[test]
fn p0_3_struct_non_nullable_field_and_p0_4_string_view_prefix_in_vector() {
    // P0-3: Struct with non-nullable field `a` containing NULL at valid parent row -> ConstraintViolation!
    let struct_ty = LogicalType::Struct(vec![
        StructField::new("a", LogicalType::Int64, false),
        StructField::new("b", LogicalType::Int64, true),
    ]);
    let child_a_with_null = Vector::from_flat(
        LogicalType::Int64,
        Validity::from_bools(&[true, false, true]),
        Data::Int64(Buffer::from_vec(vec![1, 0, 3])),
    )
    .unwrap();
    let child_b = Vector::from_flat(
        LogicalType::Int64,
        Validity::AllValid,
        Data::Int64(Buffer::from_vec(vec![10, 20, 30])),
    )
    .unwrap();

    // Parent row 1 is valid, so NULL in non-nullable field `a` MUST be rejected!
    assert_eq!(
        Vector::new_struct(
            struct_ty.clone(),
            3,
            vec![child_a_with_null.clone(), child_b.clone()],
            Validity::AllValid,
        )
        .unwrap_err()
        .kind(),
        ErrorKind::ConstraintViolation
    );

    // If parent row 1 is itself NULL, child_a's NULL at row 1 is masked out and allowed!
    let masked_struct = Vector::new_struct(
        struct_ty,
        3,
        vec![child_a_with_null, child_b],
        Validity::from_bools(&[true, false, true]),
    )
    .unwrap();
    assert_eq!(masked_struct.null_count(), 1);

    // P0-4: Vector::new_string_view rejects corrupted outlined prefix!
    let arena = Buffer::from_vec(b"aaaa_long_string_value".to_vec());
    let bad_view = StringView::new_outlined_from_parts(22, *b"zzzz", 0).unwrap();
    assert_eq!(
        Vector::new_string_view(
            LogicalType::Utf8,
            Buffer::from_vec(vec![bad_view]),
            arena,
            Validity::AllValid,
        )
        .unwrap_err()
        .kind(),
        ErrorKind::Corruption
    );
}

#[test]
fn p1_2_dict_identity_aba_immunity_cross_file_and_mem_tier_safety() {
    let (v1, a1) = build_string_view_vec(&[b"us-east", b"eu-west"]);
    let dict_vals_a =
        Arc::new(Vector::new_string_view(LogicalType::Utf8, v1, a1, Validity::AllValid).unwrap());
    let (v2, a2) = build_string_view_vec(&[b"eu-west", b"us-east"]);
    let dict_vals_b =
        Arc::new(Vector::new_string_view(LogicalType::Utf8, v2, a2, Validity::AllValid).unwrap());

    // 1. ABA immunity: capture SharedValuesArc handle, then drop all strong Arc<Vector> refs.
    let stale_id = {
        let (vt, at) = build_string_view_vec(&[b"ephemeral"]);
        let tmp_arc = Arc::new(
            Vector::new_string_view(LogicalType::Utf8, vt, at, Validity::AllValid).unwrap(),
        );
        let id = DictIdentity::from_shared_values(&tmp_arc);
        assert!(id.is_code_space_compatible(&id));
        id
    };
    // After `tmp_arc` is dropped, `stale_id` is dead and NEVER matches anything (not even itself!).
    assert!(!stale_id.is_code_space_compatible(&stale_id));
    assert!(!stale_id.is_code_space_compatible(&DictIdentity::from_shared_values(&dict_vals_a)));

    // Mismatched SharedValuesArc passed to Vector::new_dictionary fails closed.
    let wrong_shared_id = DictIdentity::from_shared_values(&dict_vals_b);
    assert_eq!(
        Vector::new_dictionary(
            DictCodes::UInt16(Buffer::from_vec(vec![0u16])),
            Arc::clone(&dict_vals_a),
            Validity::AllValid,
            true,
            wrong_shared_id,
        )
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );

    // 2. Two local file dictionaries (even BOTH is_stable == true) are incompatible.
    let file1_local = Vector::new_dictionary(
        DictCodes::UInt16(Buffer::from_vec(vec![0u16, 1])),
        Arc::clone(&dict_vals_a),
        Validity::AllValid,
        true,
        DictIdentity::local(101),
    )
    .unwrap();
    let file2_local = Vector::new_dictionary(
        DictCodes::UInt16(Buffer::from_vec(vec![0u16, 1])),
        Arc::clone(&dict_vals_b),
        Validity::AllValid,
        true,
        DictIdentity::local(202),
    )
    .unwrap();
    assert!(!file1_local.is_dict_code_space_compatible_with(&file2_local));
    assert!(!DictIdentity::local(101).is_compatible_with(&DictIdentity::local(101)));

    // 3. Same live SharedValuesArc + both is_stable == true => compatible.
    let shared_id_a = DictIdentity::from_shared_values(&dict_vals_a);
    let sb1 = Vector::new_dictionary(
        DictCodes::UInt16(Buffer::from_vec(vec![0u16, 1])),
        Arc::clone(&dict_vals_a),
        Validity::AllValid,
        true,
        shared_id_a.clone(),
    )
    .unwrap();
    let sb2 = Vector::new_dictionary(
        DictCodes::UInt16(Buffer::from_vec(vec![1u16, 0])),
        Arc::clone(&dict_vals_a),
        Validity::AllValid,
        true,
        shared_id_a.clone(),
    )
    .unwrap();
    assert!(sb1.is_dict_code_space_compatible_with(&sb2));

    // Unstable dictionary (is_stable == false) => incompatible even on same Arc.
    let sb_unstable = Vector::new_dictionary(
        DictCodes::UInt16(Buffer::from_vec(vec![0u16, 1])),
        Arc::clone(&dict_vals_a),
        Validity::AllValid,
        false,
        shared_id_a,
    )
    .unwrap();
    assert!(!sb1.is_dict_code_space_compatible_with(&sb_unstable));

    // 4. Only stable versions of one append-only generation can merge codes.
    let id = DictId::new_v7();
    let g_v1 = DictIdentity::global(id, 1);
    let g_v5 = DictIdentity::global(id.to_string().parse().unwrap(), 5);
    let rebuilt = DictIdentity::global(DictId::new_v7(), 1);
    let unknown = DictIdentity::global(DictId::nil(), 1);
    assert!(g_v1.can_merge_codes(&g_v5, true, true));
    assert!(!g_v1.can_merge_codes(&g_v5, false, true));
    assert!(!g_v1.can_merge_codes(&g_v5, true, false));
    assert!(!g_v1.is_code_space_compatible(&rebuilt));
    assert!(!unknown.is_code_space_compatible(&unknown));
    assert!(!g_v1.is_code_space_compatible(&unknown));
    assert!(!g_v1.is_code_space_compatible(&DictIdentity::local(1)));
    assert!(!g_v1.is_code_space_compatible(&DictIdentity::from_shared_values(&dict_vals_a)));

    let global_batch = Vector::new_dictionary(
        DictCodes::UInt32(Buffer::from_vec(vec![0u32, 1])),
        Arc::clone(&dict_vals_a),
        Validity::AllValid,
        true,
        g_v1,
    )
    .unwrap();
    let (mv, ma) = build_string_view_vec(&[b"us-east", b"eu-west"]);
    let mem_tier_batch =
        Vector::new_string_view(LogicalType::Utf8, mv, ma, Validity::AllValid).unwrap();
    assert!(!global_batch.is_dict_code_space_compatible_with(&mem_tier_batch));
}

#[test]
fn fsst_non_zero_offset_slice_binary_and_all_11_forms_zero_row_boundary() {
    // 1. FSST non-zero offset slicing + Binary + NULL row.
    let table = Arc::new(FsstSymbolTable::from_slices(&[b"https://", b".org"]).unwrap());
    let codes = Buffer::from_vec(vec![
        0u8,
        FsstSymbolTable::ESCAPE_CODE,
        b'a',
        1, // row 0: "https://a.org"
        0,
        FsstSymbolTable::ESCAPE_CODE,
        b'b', // row 1: "https://b"
        0,
        1, // row 2: "https://.org"
    ])
    .into_page();
    let offsets = Buffer::from_vec(vec![0u32, 4, 7, 9]).into_page();
    let fsst = Vector::new_fsst(
        LogicalType::Binary,
        Arc::clone(&table),
        codes,
        offsets,
        Validity::from_bools(&[true, false, true]),
    )
    .unwrap();
    let fsst_sub = fsst.slice(1, 2).unwrap();
    assert_eq!(fsst_sub.len(), 2);
    assert_eq!(fsst_sub.is_valid(0), Some(false));
    assert_eq!(fsst_sub.is_valid(1), Some(true));
    if let Form::Fsst {
        symbols,
        codes,
        offsets,
    } = fsst_sub.form()
    {
        let offs = offsets.as_slice();
        let mut out = Vec::new();
        symbols
            .decode_row(
                &codes.as_slice()[offs[1] as usize..offs[2] as usize],
                &mut out,
            )
            .unwrap();
        assert_eq!(out, b"https://.org");
    } else {
        panic!("expected Fsst");
    }

    // 2. P2-6: All 11 Form variants at 0 rows (len == 0) construct & slice cleanly with AllValid!
    let zero_flat = Vector::from_flat(
        LogicalType::Int64,
        Validity::AllValid,
        Data::Int64(Buffer::empty()),
    )
    .unwrap();
    let zero_const = Vector::new_constant(ScalarValue::Null(LogicalType::Int64), 0).unwrap();
    let zero_seq = Vector::new_sequence(
        LogicalType::Int64,
        0,
        Validity::AllValid,
        SequenceValue::I64(0),
        SequenceValue::I64(1),
    )
    .unwrap();
    let zero_dict = Vector::new_dictionary(
        DictCodes::UInt16(Buffer::empty()),
        Arc::new(zero_flat.clone()),
        Validity::AllValid,
        true,
        DictIdentity::local(0),
    )
    .unwrap();
    let zero_gathered = Vector::new_gathered(
        Buffer::empty(),
        Arc::new(zero_flat.clone()),
        Validity::AllValid,
    )
    .unwrap();
    let zero_bp = Vector::new_bit_packed(
        LogicalType::Int64,
        0,
        Validity::AllValid,
        0,
        4,
        BitPackLayout::FastLanes1024,
        Buffer::empty(),
    )
    .unwrap();
    let zero_rle = Vector::new_rle(zero_flat.clone(), Buffer::empty(), Validity::AllValid).unwrap();
    let zero_sv = Vector::new_string_view(
        LogicalType::Utf8,
        Buffer::empty(),
        Buffer::empty(),
        Validity::AllValid,
    )
    .unwrap();
    let zero_fsst = Vector::new_fsst(
        LogicalType::Utf8,
        table,
        Buffer::empty(),
        Buffer::from_vec(vec![0u32]),
        Validity::AllValid,
    )
    .unwrap();
    let zero_list = Vector::new_list(
        LogicalType::List(Box::new(LogicalType::Int64)),
        ListOffsets::UInt32(Buffer::from_vec(vec![0u32])),
        zero_flat.clone(),
        Validity::AllValid,
    )
    .unwrap();
    let zero_struct = Vector::new_struct(
        LogicalType::Struct(vec![StructField::new("x", LogicalType::Int64, false)]),
        0,
        vec![zero_flat.clone()],
        Validity::AllValid,
    )
    .unwrap();

    let all_zero = [
        zero_flat,
        zero_const,
        zero_seq,
        zero_dict,
        zero_gathered,
        zero_bp,
        zero_rle,
        zero_sv,
        zero_fsst,
        zero_list,
        zero_struct,
    ];
    assert_eq!(all_zero.len(), FormKind::ALL.len());
    for (vec, &expected_kind) in all_zero.iter().zip(FormKind::ALL.iter()) {
        assert_eq!(vec.form_kind(), expected_kind);
        assert_eq!(vec.len(), 0);
        assert!(vec.is_empty());
        assert_eq!(vec.validity(), &Validity::AllValid);
        let s = vec.slice(0, 0).unwrap();
        assert_eq!(s.len(), 0);
        assert_eq!(s.validity(), &Validity::AllValid);
    }
}

#[test]
fn route_b_schema_free_chunk_validate_against_duplicates_and_byte_accounting() {
    // Route B: Schema allows duplicate column names (`SELECT e.id, m.id`) and derived expressions!
    let self_join_schema = Schema::new(vec![
        Field::non_null("id", LogicalType::Int64),
        Field::nullable("id", LogicalType::Int64),
        Field::non_null("", LogicalType::UInt64), // anonymous derived expression
    ]);

    let active_pins = Arc::new(AtomicUsize::new(0));
    let raw_vals: [u64; 4] = [100, 200, 300, 400];
    let mut raw_bytes = Vec::with_capacity(32);
    for v in raw_vals {
        raw_bytes.extend_from_slice(&v.to_ne_bytes());
    }
    let pin = TrackedAlignedPin::new(&raw_bytes, Arc::clone(&active_pins));

    let col0 = Vector::from_flat(
        LogicalType::Int64,
        Validity::AllValid,
        Data::Int64(Buffer::from_vec(vec![1i64, 2, 3, 4])),
    )
    .unwrap();
    let col1 = Vector::from_flat(
        LogicalType::Int64,
        Validity::from_bools(&[true, false, true, true]),
        Data::Int64(Buffer::from_vec(vec![10i64, 0, 30, 40]).into_page()),
    )
    .unwrap();
    let col2 = Vector::from_flat(
        LogicalType::UInt64,
        Validity::AllValid,
        Data::UInt64(Buffer::from_pin(Arc::clone(&pin), 0, 4).unwrap()),
    )
    .unwrap();

    let sel = Selection::from_mask_auto(4, vec![0b1101u64].into_boxed_slice()).unwrap();
    let chunk = Chunk::with_selection(4, vec![col0.clone(), col1.clone(), col2.clone()], Some(sel))
        .unwrap();

    // Boundary validation against duplicate-name / anonymous-column logical Schema succeeds!
    chunk.validate_against(&self_join_schema).unwrap();
    assert_eq!(
        chunk.types().cloned().collect::<Vec<_>>(),
        self_join_schema.types().cloned().collect::<Vec<_>>()
    );

    assert_eq!(chunk.row_count(), 4);
    assert_eq!(chunk.active_row_count(), 3);
    assert!(chunk.has_active_rows());
    assert!(!chunk.is_empty());
    assert_eq!(chunk.column_count(), 3);
    assert!(chunk.is_pinned());
    assert!(!chunk.selection().unwrap().has_materialized_indices());

    // Exact byte accounting across Owned / Shared / Pinned.
    assert_eq!(
        chunk.owned_bytes(),
        col0.owned_bytes() + col1.owned_bytes() + size_of::<u64>()
    );
    assert_eq!(chunk.shared_page_bytes(), col1.shared_page_bytes());
    assert_eq!(chunk.pinned_bytes(), 4 * size_of::<u64>());

    // Slicing and selection intersection.
    let sub = chunk.slice(1, 3).unwrap();
    assert_eq!(sub.row_count(), 3);
    assert_eq!(sub.active_row_count(), 2);
    assert_eq!(sub.selection().unwrap().as_indices(), &[1, 2]);

    let second = Selection::from_mask_auto(4, vec![0b0111u64].into_boxed_slice()).unwrap();
    let filtered = chunk.with_applied_selection(second).unwrap();
    assert_eq!(filtered.active_row_count(), 2);
    assert!(!filtered.selection().unwrap().has_materialized_indices());

    // detach_pin() releases all underlying pins when originals drop.
    let detached = chunk.detach_pin();
    assert!(!detached.is_pinned());
    assert_eq!(detached.pinned_bytes(), 0);
    drop(filtered);
    drop(sub);
    drop(chunk);
    drop(col2);
    drop(pin);
    assert_eq!(active_pins.load(AtomicOrdering::SeqCst), 0);

    // Large 16384-row Chunk succeeds with Chunk::new (P1-4), while Chunk::with_max_rows(..., 8192) rejects it.
    let big_col = Vector::new_constant(ScalarValue::Int64(1), 16_384).unwrap();
    let big_chunk = Chunk::new(16_384, vec![big_col.clone()]).unwrap();
    assert_eq!(big_chunk.row_count(), 16_384);
    assert_eq!(
        Chunk::with_max_rows(16_384, vec![big_col], None, VECTOR_SIZE)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );

    // Boundary validation rejections via validate_against:
    // 1. Non-nullable schema field vs nullable column containing NULL -> ConstraintViolation.
    let strict_schema = Schema::new(vec![
        Field::non_null("a", LogicalType::Int64),
        Field::non_null("b", LogicalType::Int64),
        Field::non_null("c", LogicalType::UInt64),
    ]);
    assert_eq!(
        detached
            .validate_against(&strict_schema)
            .unwrap_err()
            .kind(),
        ErrorKind::ConstraintViolation
    );

    // 2. Column count mismatch -> InvalidInput.
    let short_schema = Schema::new(vec![Field::non_null("a", LogicalType::Int64)]);
    assert_eq!(
        detached.validate_against(&short_schema).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );

    // 3. Type mismatch -> Type.
    let wrong_ty_schema = Schema::new(vec![
        Field::non_null("a", LogicalType::Int32),
        Field::nullable("b", LogicalType::Int64),
        Field::non_null("c", LogicalType::UInt64),
    ]);
    assert_eq!(
        detached
            .validate_against(&wrong_ty_schema)
            .unwrap_err()
            .kind(),
        ErrorKind::Type
    );

    // 4. Selection mismatch & > MAX_VECTOR_CHUNK_SIZE rejected.
    assert_eq!(
        Chunk::new_zero_cols(4, Some(Selection::empty(5).unwrap()))
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Chunk::new_zero_cols(MAX_VECTOR_CHUNK_SIZE + 1, None)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
}

//! FSST symbol table contract for [`crate::Form::Fsst`].
//!
//! Aligned with `docs/zh/design/vector-engine.md` §4.2:
//! - Up to 255 variable-length symbols (`1..=8` bytes each) packed in 8-byte slots.
//! - Byte code `0xFF` (`ESCAPE_CODE`) escapes a single literal byte that follows immediately.

use std::mem::size_of;

use brew_common::BrewError;

/// Immutable FSST symbol table shared via `Arc<FsstSymbolTable>` by [`crate::Form::Fsst`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FsstSymbolTable {
    symbols: Vec<[u8; 8]>,
    lengths: Vec<u8>,
}

impl FsstSymbolTable {
    /// Maximum number of dictionary symbols (`0..255`; code `255` is the escape byte).
    pub const MAX_SYMBOLS: usize = 255;

    /// Byte code indicating that the immediately following byte is a literal byte.
    pub const ESCAPE_CODE: u8 = 0xFF;

    /// Maximum byte length of a single FSST symbol.
    pub const MAX_SYMBOL_LEN: usize = 8;

    /// Creates a validated symbol table from packed 8-byte symbol entries and their lengths.
    pub fn new(symbols: Vec<[u8; 8]>, lengths: Vec<u8>) -> Result<Self, BrewError> {
        if symbols.len() != lengths.len() {
            return Err(BrewError::invalid_input(format!(
                "FsstSymbolTable length mismatch: {} symbols vs {} lengths",
                symbols.len(),
                lengths.len()
            )));
        }
        if symbols.len() > Self::MAX_SYMBOLS {
            return Err(BrewError::invalid_input(format!(
                "FsstSymbolTable supports at most {} symbols, got {}",
                Self::MAX_SYMBOLS,
                symbols.len()
            )));
        }
        for (idx, (&sym, &len)) in symbols.iter().zip(lengths.iter()).enumerate() {
            if len == 0 || (len as usize) > Self::MAX_SYMBOL_LEN {
                return Err(BrewError::invalid_input(format!(
                    "FsstSymbolTable symbol[{idx}] length must be in 1..={}, got {len}",
                    Self::MAX_SYMBOL_LEN
                )));
            }
            if sym[len as usize..].iter().any(|&b| b != 0) {
                return Err(BrewError::invalid_input(format!(
                    "FsstSymbolTable symbol[{idx}] has non-zero padding bytes beyond len {len}"
                )));
            }
        }
        Ok(Self { symbols, lengths })
    }

    /// Constructs a validated symbol table from byte slices (`1..=8` bytes each).
    pub fn from_slices(slices: &[&[u8]]) -> Result<Self, BrewError> {
        if slices.len() > Self::MAX_SYMBOLS {
            return Err(BrewError::invalid_input(format!(
                "FsstSymbolTable supports at most {} symbols, got {}",
                Self::MAX_SYMBOLS,
                slices.len()
            )));
        }
        let mut symbols = Vec::with_capacity(slices.len());
        let mut lengths = Vec::with_capacity(slices.len());
        for (idx, s) in slices.iter().enumerate() {
            if s.is_empty() || s.len() > Self::MAX_SYMBOL_LEN {
                return Err(BrewError::invalid_input(format!(
                    "FsstSymbolTable symbol[{idx}] slice length must be in 1..={}, got {}",
                    Self::MAX_SYMBOL_LEN,
                    s.len()
                )));
            }
            let mut slot = [0u8; 8];
            slot[..s.len()].copy_from_slice(s);
            symbols.push(slot);
            lengths.push(s.len() as u8);
        }
        Ok(Self { symbols, lengths })
    }

    /// Number of symbols in this table (`0..=255`).
    #[inline]
    pub fn len(&self) -> usize {
        self.symbols.len()
    }

    /// Returns `true` if the symbol table contains zero symbols (pure escape-literal encoding).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.symbols.is_empty()
    }

    /// Looks up the byte slice for symbol `code`, or `None` if `code` is out of bounds or escape.
    #[inline]
    pub fn symbol(&self, code: u8) -> Option<&[u8]> {
        let idx = code as usize;
        let sym = self.symbols.get(idx)?;
        let len = *self.lengths.get(idx)? as usize;
        Some(&sym[..len])
    }

    /// Decodes a single compressed FSST row into `out`.
    pub fn decode_row(&self, compressed: &[u8], out: &mut Vec<u8>) -> Result<(), BrewError> {
        let mut i = 0usize;
        while i < compressed.len() {
            let code = compressed[i];
            i += 1;
            if code == Self::ESCAPE_CODE {
                let Some(&lit) = compressed.get(i) else {
                    return Err(BrewError::corruption(
                        "truncated FSST escape sequence at end of compressed row",
                    ));
                };
                out.push(lit);
                i += 1;
            } else if let Some(sym) = self.symbol(code) {
                out.extend_from_slice(sym);
            } else {
                return Err(BrewError::corruption(format!(
                    "FSST symbol code {code} out of range for table of {} symbol(s)",
                    self.symbols.len()
                )));
            }
        }
        Ok(())
    }

    /// Exact heap capacity bytes owned by this symbol table.
    #[inline]
    pub fn owned_bytes(&self) -> usize {
        self.symbols.capacity() * size_of::<[u8; 8]>() + self.lengths.capacity()
    }
}

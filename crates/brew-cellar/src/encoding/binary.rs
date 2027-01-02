//! Cellar v1 primitive encodings and independent object framing.

use brew_common::{BrewError, BrewResult};

const MAGIC: &[u8; 4] = b"CLLR";
const VERSION: u8 = 1;
const HEADER_LEN: usize = 16;
pub(super) const MAX_BYTES: usize = 16 << 20;
pub(super) const MAX_ITEMS: usize = 65_536;

const CRC_TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut v = i as u32;
        let mut j = 0;
        while j < 8 {
            v = (v >> 1) ^ if v & 1 == 1 { 0x82f6_3b78 } else { 0 };
            j += 1;
        }
        table[i] = v;
        i += 1;
    }
    table
};

pub(super) fn crc32c(header: &[u8], body: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &b in header.iter().chain(body) {
        crc = CRC_TABLE[((crc as u8) ^ b) as usize] ^ (crc >> 8);
    }
    !crc
}

pub(super) struct Encoder(Vec<u8>);

impl Encoder {
    pub(super) fn object(kind: u8) -> Self {
        let mut bytes = Vec::with_capacity(256);
        bytes.extend(MAGIC);
        bytes.extend([kind, VERSION]);
        bytes.extend((HEADER_LEN as u16).to_le_bytes());
        bytes.resize(HEADER_LEN, 0);
        Self(bytes)
    }

    pub(super) fn finish(mut self) -> BrewResult<Vec<u8>> {
        self.check_size(0)?;
        let len = (self.0.len() - HEADER_LEN) as u32;
        self.0[8..12].copy_from_slice(&len.to_le_bytes());
        let crc = crc32c(&self.0[..12], &self.0[HEADER_LEN..]);
        self.0[12..16].copy_from_slice(&crc.to_le_bytes());
        Ok(self.0)
    }

    pub(super) fn check_size(&self, extra: usize) -> BrewResult<()> {
        if self.0.len().saturating_add(extra) > MAX_BYTES {
            return Err(BrewError::invalid_input(
                "Cellar metadata exceeds size limit",
            ));
        }
        Ok(())
    }

    pub(super) fn byte(&mut self, v: u8) {
        self.0.push(v);
    }
    pub(super) fn bytes(&mut self, v: &[u8]) {
        self.0.extend_from_slice(v);
    }
    pub(super) fn u32(&mut self, v: u32) {
        self.bytes(&v.to_le_bytes());
    }

    fn length(&mut self, n: usize) {
        self.varint(n as u64);
    }

    pub(super) fn varint(&mut self, mut n: u64) {
        while n >= 128 {
            self.byte(n as u8 | 0x80);
            n >>= 7;
        }
        self.byte(n as u8);
    }

    pub(super) fn count(&mut self, n: usize) -> BrewResult<()> {
        if n > MAX_ITEMS {
            return Err(BrewError::invalid_input("too many metadata items"));
        }
        self.check_size(0)?;
        self.length(n);
        Ok(())
    }

    pub(super) fn string(&mut self, s: &str) -> BrewResult<()> {
        self.check_size(s.len())?;
        self.length(s.len());
        self.bytes(s.as_bytes());
        Ok(())
    }

    /// Backpatch the fixed width after writing directly into the parent.
    pub(super) fn framed(
        &mut self,
        write: impl FnOnce(&mut Self) -> BrewResult<()>,
    ) -> BrewResult<()> {
        let start = self.0.len();
        self.u32(0);
        write(self)?;
        self.check_size(0)?;
        let len = (self.0.len() - start - 4) as u32;
        self.0[start..start + 4].copy_from_slice(&len.to_le_bytes());
        Ok(())
    }

    pub(super) fn section(
        &mut self,
        tag: u16,
        write: impl FnOnce(&mut Self) -> BrewResult<()>,
    ) -> BrewResult<()> {
        let mut payload = Self(Vec::new());
        write(&mut payload)?;
        self.bytes(&tag.to_le_bytes());
        self.check_size(payload.0.len())?;
        self.length(payload.0.len());
        self.bytes(&payload.0);
        Ok(())
    }
}

pub(super) struct Decoder<'a>(&'a [u8]);

impl<'a> Decoder<'a> {
    pub(super) fn object(bytes: &'a [u8], kind: u8) -> BrewResult<Self> {
        if !(HEADER_LEN..=MAX_BYTES).contains(&bytes.len()) || !bytes.starts_with(MAGIC) {
            return Err(BrewError::corruption("invalid Cellar object framing"));
        }
        let mut r = Self(&bytes[4..]);
        let actual_kind = r.byte()?;
        let version = r.byte()?;
        let header = r.u16()? as usize;
        let body = r.u32()? as usize;
        let crc = r.u32()?;
        if header != HEADER_LEN || body != r.0.len() || crc != crc32c(&bytes[..12], r.0) {
            return Err(BrewError::corruption(
                "invalid Cellar object size or checksum",
            ));
        }
        if actual_kind != kind || version != VERSION {
            return Err(BrewError::unsupported(
                "unknown Cellar object kind or encoding version",
            ));
        }
        Ok(r)
    }

    pub(super) fn empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn take(&mut self, n: usize) -> BrewResult<&'a [u8]> {
        let (value, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| BrewError::corruption("truncated Cellar metadata"))?;
        self.0 = rest;
        Ok(value)
    }
    pub(super) fn array<const N: usize>(&mut self) -> BrewResult<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("exact slice length"))
    }
    pub(super) fn byte(&mut self) -> BrewResult<u8> {
        Ok(self.take(1)?[0])
    }
    pub(super) fn boolean(&mut self) -> BrewResult<bool> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(BrewError::corruption("noncanonical boolean")),
        }
    }
    pub(super) fn peek_tag(&self) -> BrewResult<u16> {
        Self(self.0).u16()
    }
    pub(super) fn u16(&mut self) -> BrewResult<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }
    pub(super) fn u32(&mut self) -> BrewResult<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    pub(super) fn frame(&mut self) -> BrewResult<Self> {
        let len = self.u32()? as usize;
        Ok(Self(self.take(len)?))
    }

    pub(super) fn remaining(&self) -> &'a [u8] {
        self.0
    }

    pub(super) fn varint(&mut self) -> BrewResult<u64> {
        let mut n = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            if (shift == 63 && b > 1) || (shift != 0 && b == 0) {
                return Err(BrewError::corruption("invalid metadata varint"));
            }
            n |= u64::from(b & 127) << shift;
            if b < 128 {
                return Ok(n);
            }
        }
        unreachable!("tenth byte is bounded to one bit")
    }

    pub(super) fn var_u32(&mut self) -> BrewResult<u32> {
        u32::try_from(self.varint()?)
            .map_err(|_| BrewError::corruption("metadata varint exceeds u32"))
    }

    fn length(&mut self) -> BrewResult<usize> {
        Ok(self.var_u32()? as usize)
    }

    pub(super) fn string(&mut self) -> BrewResult<String> {
        let len = self.length()?;
        let s = std::str::from_utf8(self.take(len)?)
            .map_err(|_| BrewError::corruption("invalid metadata UTF-8"))?;
        Ok(s.to_owned())
    }

    pub(super) fn section(&mut self) -> BrewResult<Self> {
        let len = self.length()?;
        Ok(Self(self.take(len)?))
    }

    pub(super) fn count(&mut self, minimum_width: usize) -> BrewResult<usize> {
        let n = self.length()?;
        if n > MAX_ITEMS || n > self.0.len() / minimum_width {
            return Err(BrewError::corruption("invalid metadata collection size"));
        }
        Ok(n)
    }

    pub(super) fn list<T>(
        &mut self,
        width: usize,
        mut read: impl FnMut(&mut Self) -> BrewResult<T>,
    ) -> BrewResult<Vec<T>> {
        let n = self.count(width)?;
        // Nested lists may claim overlapping bytes. Grow only with decoded items.
        let mut values = Vec::new();
        for _ in 0..n {
            values.push(read(self)?);
        }
        Ok(values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_check_value() {
        assert_eq!(crc32c(b"1234", b"56789"), 0xe306_9283);
    }

    #[test]
    fn collection_limit_applies_even_when_the_payload_is_large_enough() {
        let mut w = Encoder(Vec::new());
        w.count(MAX_ITEMS).unwrap();
        w.bytes(&vec![0; MAX_ITEMS]);
        assert_eq!(Decoder(&w.0).count(1).unwrap(), MAX_ITEMS);
        assert!(w.count(MAX_ITEMS + 1).is_err());
        let mut oversized = Encoder(Vec::new());
        oversized.length(MAX_ITEMS + 1);
        oversized.bytes(&vec![0; MAX_ITEMS + 1]);
        assert!(Decoder(&oversized.0).count(1).is_err());
    }

    #[test]
    fn canonical_u64_varints() {
        for n in [
            0,
            127,
            128,
            u64::from(u32::MAX) + 1,
            i64::MAX as u64,
            u64::MAX,
        ] {
            let mut w = Encoder(Vec::new());
            w.varint(n);
            let mut r = Decoder(&w.0);
            assert_eq!(r.varint().unwrap(), n);
            assert!(r.empty());
        }
        for last in [0, 2, 128, 255] {
            let mut invalid = [0xff; 10];
            invalid[9] = last;
            assert!(Decoder(&invalid).varint().is_err());
        }
    }

    #[test]
    fn canonical_lengths() {
        for n in [0, 127, 128, 16383, 16384, u32::MAX as usize] {
            let mut w = Encoder(Vec::new());
            w.length(n);
            assert_eq!(Decoder(&w.0).length().unwrap(), n);
        }
        for bytes in [&[0x80, 0][..], &[0xff; 5], &[0x80, 0x80, 0x80, 0x80, 0x10]] {
            assert!(Decoder(bytes).length().is_err());
        }
    }
}

//! The hash functions of the passwords, from the library of the TLS provider, so that a build has
//! one SHA-256.

use std::num::NonZeroU32;

#[cfg(feature = "tls-aws-lc")]
use aws_lc_rs as lib;
#[cfg(all(feature = "tls-ring", not(feature = "tls-aws-lc")))]
use ring as lib;

/// A hash for the end point of a TLS channel binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Digest {
    Sha256,
    Sha384,
    Sha512,
}

/// The hash `digest` of `bytes`.
pub fn digest(digest: Digest, bytes: &[u8]) -> Vec<u8> {
    let algorithm = match digest {
        Digest::Sha256 => &lib::digest::SHA256,
        Digest::Sha384 => &lib::digest::SHA384,
        Digest::Sha512 => &lib::digest::SHA512,
    };
    lib::digest::digest(algorithm, bytes).as_ref().to_vec()
}

/// The cryptographic hash provider of the server, backed by the active TLS crypto library.
#[derive(Debug, Clone, Copy)]
pub struct Provider;

impl Provider {
    /// Computes SHA-256 over the concatenation of `parts`.
    #[must_use]
    pub fn sha256(&self, parts: &[&[u8]]) -> [u8; 32] {
        let mut context = lib::digest::Context::new(&lib::digest::SHA256);
        for part in parts {
            context.update(part);
        }
        let mut out = [0; 32];
        out.copy_from_slice(context.finish().as_ref());
        out
    }

    /// Computes HMAC-SHA-256 with `key` over the concatenation of `parts`.
    #[must_use]
    pub fn hmac_sha256(&self, key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
        let key = lib::hmac::Key::new(lib::hmac::HMAC_SHA256, key);
        let mut context = lib::hmac::Context::with_key(&key);
        for part in parts {
            context.update(part);
        }
        let mut out = [0; 32];
        out.copy_from_slice(context.sign().as_ref());
        out
    }

    /// Derives a 32-byte key via PBKDF2-HMAC-SHA-256.
    #[must_use]
    pub fn pbkdf2_sha256(&self, password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
        let mut out = [0; 32];
        let iterations = NonZeroU32::new(iterations).unwrap_or(NonZeroU32::MIN);
        lib::pbkdf2::derive(lib::pbkdf2::PBKDF2_HMAC_SHA256, iterations, salt, password, &mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::Provider;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn vectors() {
        assert_eq!(
            hex(&Provider.sha256(&[b"a", b"bc"])),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        // RFC 4231, test case 2.
        assert_eq!(
            hex(&Provider.hmac_sha256(b"Jefe", &[b"what do ya want ", b"for nothing?"])),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        // RFC 7914, section 11, the first 32 bytes.
        assert_eq!(
            hex(&Provider.pbkdf2_sha256(b"passwd", b"salt", 1)),
            "55ac046e56e3089fec1691c22544b605f94185216dde0465e68b9d57c20dacbc"
        );
    }
}

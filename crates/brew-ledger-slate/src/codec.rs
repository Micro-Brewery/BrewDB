//! Ledger format v1. Key tags isolate bookkeeping from arbitrary application bytes.
use brew_common::{BrewError, BrewResult};
use brew_ledger::{Decision, Key, Namespace, Revision, TxnId, WriteOp};
use slatedb::KeyValue;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

pub(super) const FORMAT: &[u8] = b"BrewLedger\x01";
pub(super) const ID: &[u8] = b"\x00identity";
pub(super) const LATEST: &[u8] = b"\x00latest";

pub(super) fn revision(seq: u64) -> BrewResult<Revision> {
    NonZeroU64::new(seq)
        .map(Revision)
        .ok_or_else(|| BrewError::corruption("zero Ledger revision"))
}

pub(super) fn decision_key(id: TxnId) -> Vec<u8> {
    let mut key = vec![1];
    key.extend(id.to_bytes());
    key
}

pub(super) fn namespace(scope: Namespace) -> Vec<u8> {
    match scope {
        Namespace::System => vec![2],
        Namespace::Database(id) => {
            let mut key = vec![3];
            key.extend(id.to_bytes());
            key
        }
    }
}

// SlateDB v1 rows encode prefix and suffix lengths in 16 bits even though
// WriteBatch accepts larger keys. Reject them before they can reach the WAL.
pub(super) fn check_len(scope: Namespace, bytes: &[u8]) -> BrewResult<()> {
    let tag = match scope {
        Namespace::System => 1,
        Namespace::Database(_) => 17,
    };
    if bytes.len() > u16::MAX as usize - tag {
        return Err(BrewError::invalid_input(
            "encoded Ledger key exceeds 65535 bytes",
        ));
    }
    Ok(())
}

pub(super) fn validate(key: &Key) -> BrewResult<()> {
    key.validate()?;
    check_len(key.namespace, &key.key)
}

pub(super) fn encode(key: &Key) -> Vec<u8> {
    let mut result = namespace(key.namespace);
    result.extend(&key.key);
    result
}

#[derive(Default)]
pub(super) struct Reads {
    pub(super) keys: BTreeSet<Key>,
    pub(super) prefixes: BTreeSet<Key>,
}

fn bytes(out: &mut Vec<u8>, v: &[u8]) {
    out.extend((v.len() as u64).to_be_bytes());
    out.extend(v)
}

// Bind exact preconditions and payloads. The ordered sets eliminate read order
// and repetition, and lengths disambiguate embedded zeros and adjacent keys.
pub(super) fn intent(ops: &BTreeMap<Key, WriteOp>, reads: Reads) -> Vec<u8> {
    let mut out = Vec::new();
    for (key, op) in ops {
        out.push(match op {
            WriteOp::Check(_) => 1,
            WriteOp::Put { .. } => 2,
            WriteOp::Delete(_) => 3,
        });
        bytes(&mut out, &encode(key));
        let expected = match op {
            WriteOp::Check(v) | WriteOp::Put { expected: v, .. } => *v,
            WriteOp::Delete(v) => Some(*v),
        };
        out.extend(expected.map_or(0, |v| v.0.get()).to_be_bytes());
        if let WriteOp::Put { value, .. } = op {
            bytes(&mut out, value)
        }
    }
    for (tag, set) in [(4, reads.keys), (5, reads.prefixes)] {
        for key in set {
            out.push(tag);
            bytes(&mut out, &encode(&key));
        }
    }
    out
}

pub(super) fn outcome(row: KeyValue, expected: Option<&[u8]>) -> BrewResult<Decision> {
    let Some((&tag, intent)) = row.value.split_last() else {
        return Err(BrewError::corruption("empty decision"));
    };
    if expected.is_some_and(|bytes| bytes != intent) {
        return Err(BrewError::invalid_input("transaction intent mismatch"));
    }
    match tag {
        0 => Ok(Decision::Conflict),
        1 => Ok(Decision::Committed(revision(row.seq)?)),
        _ => Err(BrewError::corruption("invalid decision")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ledger_v1_decision_key_preserves_prefix_and_uuid_byte_order() {
        let id = TxnId::from_u128(0x0123_4567_89ab_7cde_8fab_cdef_0123_4567);
        assert_eq!(
            decision_key(id),
            [
                0x01, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0x7c, 0xde, 0x8f, 0xab, 0xcd, 0xef, 0x01,
                0x23, 0x45, 0x67
            ]
        );
    }
}

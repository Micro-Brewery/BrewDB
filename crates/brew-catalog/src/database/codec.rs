//! V1 uses a version byte, 16-byte ID, name, engine and sorted property pairs.
//! The pair count and UTF-8 byte lengths are big-endian u32s. The storage
//! backend checks physical integrity. This codec checks structure and semantics.
use super::DatabaseEntry;
use brew_common::{BrewError, BrewResult, DatabaseId};
use std::collections::BTreeMap;

const VERSION: u8 = 1;

pub(super) fn validate_name(name: &str) -> BrewResult<()> {
    if name.trim().is_empty() || name.eq_ignore_ascii_case("system") {
        return Err(BrewError::invalid_input("empty or reserved database name"));
    }
    Ok(())
}

fn validate(id: DatabaseId, name: &str, engine: &str) -> BrewResult<()> {
    validate_name(name)?;
    if id.is_nil() || engine.trim().is_empty() {
        return Err(BrewError::invalid_input("nil database ID or empty engine"));
    }
    Ok(())
}

fn length(n: usize) -> BrewResult<u32> {
    u32::try_from(n).map_err(|_| BrewError::invalid_input("database entry too large"))
}

fn write_string(out: &mut Vec<u8>, value: &str) -> BrewResult<()> {
    let len = length(value.len())?;
    length(out.len().saturating_add(4).saturating_add(value.len()))?;
    out.extend(len.to_be_bytes());
    out.extend(value.as_bytes());
    Ok(())
}

pub(super) fn encode(entry: &DatabaseEntry) -> BrewResult<Vec<u8>> {
    validate(entry.id, &entry.name, &entry.engine)?;
    let mut out = vec![VERSION];
    out.extend(entry.id.to_bytes());
    write_string(&mut out, &entry.name)?;
    write_string(&mut out, &entry.engine)?;
    out.extend(length(entry.properties.len())?.to_be_bytes());
    for (key, value) in &entry.properties {
        write_string(&mut out, key)?;
        write_string(&mut out, value)?;
    }
    length(out.len())?;
    Ok(out)
}

fn corrupt() -> BrewError {
    BrewError::corruption("malformed database entry")
}

fn take<const N: usize>(bytes: &mut &[u8]) -> BrewResult<[u8; N]> {
    let (value, rest) = bytes.split_first_chunk().ok_or_else(corrupt)?;
    *bytes = rest;
    Ok(*value)
}

fn read_len(bytes: &mut &[u8]) -> BrewResult<usize> {
    Ok(u32::from_be_bytes(take(bytes)?) as usize)
}

fn read_string<'a>(bytes: &mut &'a [u8]) -> BrewResult<&'a str> {
    let len = read_len(bytes)?;
    std::str::from_utf8(bytes.split_off(..len).ok_or_else(corrupt)?).map_err(|_| corrupt())
}

pub(super) fn decode(mut bytes: &[u8]) -> BrewResult<DatabaseEntry> {
    let version = *bytes.split_off_first().ok_or_else(corrupt)?;
    if version != VERSION {
        return Err(BrewError::unsupported(format!(
            "database entry version {version}"
        )));
    }
    if bytes.len() >= u32::MAX as usize {
        return Err(corrupt());
    }
    let id = DatabaseId::from_bytes(take(&mut bytes)?);
    let name = read_string(&mut bytes)?;
    let engine = read_string(&mut bytes)?;
    validate(id, name, engine).map_err(|_| corrupt())?;
    let count = read_len(&mut bytes)?;
    // Each pair needs two length fields. Never reserve from an unchecked count.
    if count > bytes.len() / 8 {
        return Err(corrupt());
    }
    let mut properties = BTreeMap::<String, String>::new();
    for _ in 0..count {
        let key = read_string(&mut bytes)?;
        if properties
            .last_key_value()
            .is_some_and(|(prev, _)| prev.as_str() >= key)
        {
            return Err(corrupt());
        }
        let value = read_string(&mut bytes)?;
        properties.insert(key.to_owned(), value.to_owned());
    }
    if !bytes.is_empty() {
        return Err(corrupt());
    }
    Ok(DatabaseEntry {
        id,
        name: name.to_owned(),
        engine: engine.to_owned(),
        properties,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::ErrorKind;

    fn entry() -> DatabaseEntry {
        DatabaseEntry {
            id: DatabaseId::from_u128(1),
            name: "雨".into(),
            engine: "e".into(),
            properties: BTreeMap::from([("b".into(), "".into()), ("a".into(), "x\0".into())]),
        }
    }

    #[test]
    fn canonical_bytes_and_corrupt_lengths() {
        let mut bytes = vec![VERSION];
        bytes.extend(1u128.to_be_bytes());
        bytes.extend(b"\0\0\0\x03\xe9\x9b\xa8\0\0\0\x01e\0\0\0\x02");
        bytes.extend(b"\0\0\0\x01a\0\0\0\x02x\0\0\0\0\x01b\0\0\0\0");
        assert_eq!(encode(&entry()).unwrap(), bytes);
        assert_eq!(decode(&bytes).unwrap(), entry());
        for n in 0..bytes.len() {
            assert_eq!(
                decode(&bytes[..n]).unwrap_err().kind(),
                ErrorKind::Corruption
            );
        }
        for offset in [17, 29, 33] {
            let mut bad = bytes.clone();
            bad[offset..offset + 4].fill(255);
            assert_eq!(decode(&bad).unwrap_err().kind(), ErrorKind::Corruption);
        }
        for (offset, replacement) in [(16, 0), (21, 255), (28, b' '), (37, b'b'), (37, b'c')] {
            let mut bad = bytes.clone();
            bad[offset] = replacement;
            assert_eq!(decode(&bad).unwrap_err().kind(), ErrorKind::Corruption);
        }
        bytes.push(0);
        assert_eq!(decode(&bytes).unwrap_err().kind(), ErrorKind::Corruption);
        assert_eq!(decode(&[2]).unwrap_err().kind(), ErrorKind::Unsupported);
    }

    #[test]
    fn rejects_invalid_input() {
        for name in ["", " ", "System", "SYSTEM"] {
            assert!(
                encode(&DatabaseEntry {
                    name: name.into(),
                    ..entry()
                })
                .is_err()
            );
        }
        assert!(
            encode(&DatabaseEntry {
                id: DatabaseId::from_u128(0),
                ..entry()
            })
            .is_err()
        );
        assert!(
            encode(&DatabaseEntry {
                engine: String::new(),
                ..entry()
            })
            .is_err()
        );
    }
}

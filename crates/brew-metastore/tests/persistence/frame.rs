//! Identical experimental encoding for both layouts. No production format commitment.
use super::*;
use std::io::{Cursor, Read};

fn checksum(bytes: &[u8]) -> u32 {
    // Adler-32 detects accidental damage in the experiment.
    let (mut a, mut b) = (1u32, 0u32);
    for byte in bytes {
        a = (a + u32::from(*byte)) % 65521;
        b = (b + a) % 65521;
    }
    (b << 16) | a
}

fn blob(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u64).to_le_bytes());
    out.extend(bytes);
}
pub(super) fn encode(req: &CommitRequest, decision: Decision) -> Vec<u8> {
    let mut body = req.attempt().to_bytes().to_vec();
    let rev = match decision {
        Decision::Committed(r) => r.0.get(),
        Decision::Conflict => 0,
    };
    body.extend(rev.to_le_bytes());
    for (key, change) in req.changes() {
        match key {
            Key::Catalog(s) => {
                body.push(0);
                blob(&mut body, s.as_bytes())
            }
            Key::Mount(s) => {
                body.push(1);
                blob(&mut body, s.as_bytes())
            }
            Key::Managed { database, key } => {
                body.push(2);
                body.extend(database.to_bytes());
                blob(&mut body, key)
            }
        }
        body.push(match change {
            Change::Check(None) => 0,
            Change::Check(Some(_)) => 1,
            Change::Create { .. } => 2,
            Change::Replace { .. } => 3,
            Change::Delete(_) => 4,
        });
        if let Some(v) = change.expected() {
            body.extend(v.id.to_bytes());
            body.extend(v.revision.0.get().to_le_bytes());
        }
        if let Change::Create { id, .. } = change {
            body.extend(id.to_bytes());
        }
        if let Change::Create { value, .. } | Change::Replace { value, .. } = change {
            blob(&mut body, value);
        }
    }
    let mut out = b"BM01".to_vec();
    out.extend((body.len() as u64).to_le_bytes());
    out.extend(checksum(&out).to_le_bytes());
    out.extend(checksum(&body).to_le_bytes());
    out.extend(body);
    out
}
fn take<const N: usize>(c: &mut Cursor<&[u8]>) -> BrewResult<[u8; N]> {
    let mut bytes = [0; N];
    c.read_exact(&mut bytes).map_err(|_| bad())?;
    Ok(bytes)
}
fn number(c: &mut Cursor<&[u8]>) -> BrewResult<u64> {
    Ok(u64::from_le_bytes(take(c)?))
}
fn bytes(c: &mut Cursor<&[u8]>) -> BrewResult<Vec<u8>> {
    let size = usize::try_from(number(c)?).map_err(|_| bad())?;
    let pos = c.position() as usize;
    let end = pos.checked_add(size).ok_or_else(bad)?;
    let data = c.get_ref().get(pos..end).ok_or_else(bad)?.to_vec();
    c.set_position(end as u64);
    Ok(data)
}
fn version(c: &mut Cursor<&[u8]>) -> BrewResult<Version> {
    Ok(Version {
        id: RecordId::from_bytes(take(c)?),
        revision: Revision(NonZeroU64::new(number(c)?).ok_or_else(bad)?),
    })
}
fn decode(body: &[u8]) -> BrewResult<(CommitRequest, Decision)> {
    let mut c = Cursor::new(body);
    let attempt = AttemptId::from_bytes(take(&mut c)?);
    let decision = NonZeroU64::new(number(&mut c)?)
        .map_or(Decision::Conflict, |n| Decision::Committed(Revision(n)));
    let mut entries = vec![];
    while c.position() < body.len() as u64 {
        let key = match take::<1>(&mut c)?[0] {
            0 => Key::Catalog(String::from_utf8(bytes(&mut c)?).map_err(|_| bad())?),
            1 => Key::Mount(String::from_utf8(bytes(&mut c)?).map_err(|_| bad())?),
            2 => Key::Managed {
                database: DatabaseId::from_bytes(take(&mut c)?),
                key: bytes(&mut c)?,
            },
            _ => return Err(bad()),
        };
        let op = match take::<1>(&mut c)?[0] {
            0 => Change::Check(None),
            1 => Change::Check(Some(version(&mut c)?)),
            2 => Change::Create {
                id: RecordId::from_bytes(take(&mut c)?),
                value: bytes(&mut c)?,
            },
            3 => Change::Replace {
                expected: version(&mut c)?,
                value: bytes(&mut c)?,
            },
            4 => Change::Delete(version(&mut c)?),
            _ => return Err(bad()),
        };
        entries.push((key, op));
    }
    Ok((
        CommitRequest::new(attempt, entries).map_err(|_| bad())?,
        decision,
    ))
}

/// Only the append log permits an incomplete final frame.
pub(super) fn replay(mut data: &[u8], state: &mut State, wal: bool) -> BrewResult<usize> {
    let len = data.len();
    while !data.is_empty() {
        if data.len() < 20 {
            break;
        }
        if &data[..4] != b"BM01" || checksum(&data[..12]).to_le_bytes() != data[12..16] {
            return Err(bad());
        }
        let n = u64::from_le_bytes(data[4..12].try_into().unwrap());
        let end = usize::try_from(n)
            .ok()
            .and_then(|n| n.checked_add(20))
            .ok_or_else(bad)?;
        let Some(body) = data.get(20..end) else { break };
        if checksum(body).to_le_bytes() != data[16..20] {
            return Err(bad());
        }
        let (request, decision) = decode(body)?;
        if state.attempts.contains_key(&request.attempt()) || state.evaluate(&request)? != decision
        {
            return Err(bad());
        }
        state.apply(request, decision);
        data = &data[end..];
        if !wal && !data.is_empty() {
            return Err(bad());
        }
    }
    if !wal && (len == 0 || !data.is_empty()) {
        return Err(bad());
    }
    Ok(len - data.len())
}

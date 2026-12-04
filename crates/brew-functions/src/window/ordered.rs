//! Dedicated window semantics for a call with its own ORDER BY. The backend compares keys.
use crate::window::{
    kind::{Looks, Ranking},
    ranking::{counted_as, ntile},
};
use brew_common::{Error, Result, Value};

/// The selected frame's half-open bounds and current row in partition order.
#[derive(Debug, Clone, Copy)]
pub struct FramePosition {
    pub start: usize,
    pub end: usize,
    pub row: usize,
    /// Whether the call's keys lead the OVER keys, enabling the existing native shortcut.
    pub prefix: bool,
}
/// Counts obtained by comparing the caller's row to the frame's rows.
#[derive(Debug, Clone, Copy)]
pub struct Placement {
    pub below: usize,
    pub earlier: usize,
    pub tied: usize,
}
impl Placement {
    pub fn number(self) -> usize {
        self.below + self.earlier + 1
    }
    pub fn rank(self) -> usize {
        self.below + 1
    }
}
/// Preserve the pinned prefix behavior even when the current row lies outside its frame.
/// Peer lookup and key comparison remain lazy, avoiding scans for the prefix path.
pub fn ranked(
    ranking: Ranking,
    position: FramePosition,
    whole_order: bool,
    peer_start: impl Fn() -> usize,
    peer_end: impl Fn() -> usize,
    placed: impl Fn() -> Result<Placement>,
    argument: Option<&Value>,
) -> Result<Value> {
    let FramePosition { start: begin, end, row: at, prefix } = position;
    let width = end - begin;
    let rank = || -> Result<usize> {
        if whole_order { Ok(peer_start().max(begin) - begin + 1) } else { Ok(placed()?.rank()) }
    };
    Ok(match ranking {
        Ranking::RowNumber if prefix => counted_as(at.clamp(begin, end) - begin + 1)?,
        Ranking::RowNumber => counted_as(placed()?.number())?,
        Ranking::Rank => counted_as(rank()?)?,
        Ranking::PercentRank => {
            Value::Double(if width <= 1 { 0.0 } else { (rank()? - 1) as f64 / (width - 1) as f64 })
        }
        Ranking::CumeDist => Value::Double(if width == 0 {
            0.0
        } else {
            let reached = if whole_order {
                peer_end().min(end).max(begin) - begin
            } else {
                let placed = placed()?;
                placed.below + placed.tied
            };
            reached as f64 / width as f64
        }),
        Ranking::Ntile => {
            let place = if prefix {
                at.clamp(begin, end.saturating_sub(1).max(begin)) - begin
            } else {
                (placed()?.number() - 1).min(width.saturating_sub(1))
            };
            ntile(
                argument.ok_or_else(|| Error::internal("ntile has no bucket argument"))?,
                place,
                width,
            )?
        }
        Ranking::DenseRank => {
            return Err(Error::internal("a dense_rank with keys of its own was bound"));
        }
    })
}
/// A shift either addresses partition storage or the separately sorted frame's row list.
#[derive(Debug, Clone, Copy)]
pub enum ShiftTarget {
    PartitionRow(usize),
    OrderedFrameRow(usize),
    Outside,
}
pub fn shifted(
    look: Looks,
    offset: i64,
    position: FramePosition,
    placed: impl FnOnce() -> Result<Placement>,
) -> Result<ShiftTarget> {
    let FramePosition { start: begin, end, row: at, prefix } = position;
    let place = |held: usize| i64::try_from(held).unwrap_or(i64::MAX);
    let from = if prefix { at } else { placed()?.number() - 1 };
    let from = place(from);
    let target = crate::window::value::shifted_target(look, from, offset)?;
    if prefix {
        let landed = if target < from {
            (target >= place(begin)).then_some(target)
        } else if target > from && place(end) <= from {
            Some(place(end))
        } else if target > from {
            (target < place(end)).then_some(target)
        } else {
            Some(from)
        };
        Ok(landed
            .and_then(|row| usize::try_from(row).ok())
            .map_or(ShiftTarget::Outside, ShiftTarget::PartitionRow))
    } else {
        Ok(match usize::try_from(target) {
            Ok(target) if target < end - begin => ShiftTarget::OrderedFrameRow(target),
            _ => ShiftTarget::Outside,
        })
    }
}

//! Pool-preserving helpers for logical operator expression rewriting.
use crate::plan::{Bound, ExprRef, Plan, Share, Slice, SortKey, WindowBound};

pub(crate) fn list(
    plan: &mut Plan,
    slice: Slice,
    rewrite: &mut dyn FnMut(&mut Plan, ExprRef) -> ExprRef,
) -> Slice {
    let held = plan.expr_list(slice).to_vec();
    let changed: Vec<_> = held.iter().map(|&expr| rewrite(plan, expr)).collect();
    if changed == held { slice } else { plan.add_expr_list(&changed) }
}
pub(crate) fn keys(
    plan: &mut Plan,
    slice: Slice,
    rewrite: &mut dyn FnMut(&mut Plan, ExprRef) -> ExprRef,
) -> Slice {
    let held = plan.sort_key_list(slice).to_vec();
    let changed: Vec<_> =
        held.iter().map(|key| SortKey { expr: rewrite(plan, key.expr), ..*key }).collect();
    if changed == held { slice } else { plan.add_sort_keys(&changed) }
}
pub(crate) fn bound(
    plan: &mut Plan,
    bound: Bound,
    rewrite: &mut dyn FnMut(&mut Plan, ExprRef) -> ExprRef,
) -> Bound {
    match bound {
        Bound::Read(expr) => Bound::Read(rewrite(plan, expr)),
        other => other,
    }
}
pub(crate) fn share(
    plan: &mut Plan,
    share: Share,
    rewrite: &mut dyn FnMut(&mut Plan, ExprRef) -> ExprRef,
) -> Share {
    match share {
        Share::Read(expr) => Share::Read(rewrite(plan, expr)),
        other => other,
    }
}
pub(crate) fn window_bound(
    plan: &mut Plan,
    bound: WindowBound,
    rewrite: &mut dyn FnMut(&mut Plan, ExprRef) -> ExprRef,
) -> WindowBound {
    match bound {
        WindowBound::Preceding(expr) => WindowBound::Preceding(rewrite(plan, expr)),
        WindowBound::Following(expr) => WindowBound::Following(rewrite(plan, expr)),
        other => other,
    }
}

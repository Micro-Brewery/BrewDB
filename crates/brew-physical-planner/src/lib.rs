//! Choose executable scan/filter/project fragments before backend preparation.

#![forbid(unsafe_code)]

mod fragment;

pub use fragment::{LegacyReason, PlanAttempt, SourceResolver, plan_fragment};

#[cfg(test)]
mod tests;

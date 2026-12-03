//! Choose executable scan/filter/project plans before backend preparation.

#![forbid(unsafe_code)]

mod plan_filter;
mod plan_get;
mod plan_project;
mod planner;

pub use planner::{LegacyReason, PlanAttempt, SourceResolver, plan};

#[cfg(test)]
mod tests;

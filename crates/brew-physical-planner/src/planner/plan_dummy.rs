//! Physical planning for logical `Dummy`.

use std::sync::Arc;

use brew_common::Result;
use brew_logical_planner as logical;

use crate::{Dummy, PhysicalOperator};

pub(super) fn plan_dummy(_op: &logical::Dummy) -> Result<Arc<dyn PhysicalOperator>> {
    Ok(Arc::new(Dummy::new()))
}

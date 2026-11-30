//! Borrowed database resources and statement inputs shared by execution backends.

use brew_common::{Cancel, Memory, Session};

use crate::Pool;

/// The existing database memory and worker budgets. This view owns neither resource.
#[derive(Clone, Copy, Debug)]
pub struct Budget<'a> {
    /// Shared memory accounting.
    pub memory: &'a Memory,
    /// Shared workers.
    pub pool: &'a Pool,
}

/// One execution's identity, resources and semantic inputs. Transaction read tracking stays in
/// the engine; consumers of this view cannot reach a database or connection through it.
#[derive(Clone, Copy, Debug)]
pub struct Execution<'a> {
    /// Process-local statement identity, retained across nested work and retries.
    pub query_id: u64,
    /// Stops this execution without restarting its deadline.
    pub cancel: &'a Cancel,
    /// Resources borrowed from their existing owner.
    pub budget: Budget<'a>,
    /// Statement and transaction time, settings and SQL semantics.
    pub session: &'a Session,
}

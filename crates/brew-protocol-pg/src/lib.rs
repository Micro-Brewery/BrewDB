//! PostgreSQL network protocol handler plugin for [`brew_server::protocol::ProtocolHandler`].
//!
//! During `codex/arch-v2`, this crate establishes the protocol plugin boundary so `brew-server`
//! becomes protocol-agnostic while PostgreSQL session state, HBA rules, and extended query
//! handling migrate here in Phase 5 alongside `brew-pgwire`.

#![forbid(unsafe_code)]
#![cfg(unix)]

use brew_common::{Error, Result};
use brew_server::protocol::{ConnectionStream, ProtocolContext, ProtocolHandler};

/// PostgreSQL wire-protocol handler registered on `brew-server`.
#[derive(Debug, Default, Clone, Copy)]
pub struct PostgresProtocolHandler;

impl PostgresProtocolHandler {
    /// Creates a new PostgreSQL wire-protocol handler.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl ProtocolHandler for PostgresProtocolHandler {
    fn name(&self) -> &'static str {
        "postgres"
    }

    fn default_port(&self) -> u16 {
        5432
    }

    fn handle_connection(
        &self,
        _stream: Box<dyn ConnectionStream>,
        _context: ProtocolContext,
    ) -> Result<()> {
        Err(Error::not_implemented(
            "PostgreSQL session handler migrates from brew-server into brew-protocol-pg in Phase 5",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_postgres_protocol_identity() {
        let handler = PostgresProtocolHandler::new();
        assert_eq!(handler.name(), "postgres");
        assert_eq!(handler.default_port(), 5432);
    }
}

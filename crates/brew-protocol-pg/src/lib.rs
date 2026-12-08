//! PostgreSQL network protocol handler plugin for [`brew_server::ProtocolHandler`].
//!
//! Owns the PostgreSQL wire-protocol session state machine, authentication flows, simple and
//! extended query protocols, `COPY`, cursors, prepared statements, and `SET`/`RESET`/`SHOW`
//! session commands, plugging into the protocol-agnostic [`brew_server::Server`].

#![cfg(unix)]

mod row;
mod session;

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_server::protocol::{ConnectionStream, ProtocolContext, ProtocolHandler};
use brew_server::server::Shared;
use brew_server::stream::Stream;

pub use brew_server::{Config, Init, Server, Shutdown, init, os_user};
pub use row::RowEncoder;

/// PostgreSQL wire-protocol handler registered on [`brew_server::Server`].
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
            "PostgreSQL protocol requires a native Unix/TCP/TLS server session via handle_session",
        ))
    }

    fn handle_session(&self, shared: &Arc<Shared>, stream: Stream) -> Result<()> {
        session::run(shared, stream);
        Ok(())
    }
}

/// Starts a [`Server`] serving the PostgreSQL wire protocol using [`PostgresProtocolHandler`].
///
/// # Errors
/// Returns an error if the configuration, data directory, listeners, or authentication files fail
/// to initialize.
pub fn start(config: Config) -> std::result::Result<Server, String> {
    Server::start(config, Arc::new(PostgresProtocolHandler::new()))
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

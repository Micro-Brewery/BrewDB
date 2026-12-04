//! Protocol-agnostic server host and wire-protocol handler contracts.
//!
//! `brew-server` owns listeners, TLS/X509 termination, database lookup, and cooperative query
//! cancellation. Concrete wire protocols (`brew-protocol-pg`, and future Arrow Flight SQL or HTTP
//! handlers) implement [`ProtocolHandler`] so adding a protocol requires zero server rewrites.

use std::fmt::Debug;
use std::io::{Read, Write};
use std::sync::Arc;

use brew_common::Result;

/// Metadata describing one accepted client network connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionInfo {
    /// Human-readable remote address (for example `"127.0.0.1:54321"` or `"unix"`).
    pub peer_addr: String,
    /// Whether TLS has already been negotiated on the transport.
    pub is_tls: bool,
    /// Optional target database name resolved during connection setup.
    pub database: Option<String>,
}

/// Host services exposed by `brew-server` to any registered [`ProtocolHandler`].
pub trait ServerHost: Debug + Send + Sync {
    /// Lists database names currently served by this host.
    fn database_names(&self) -> Vec<String>;

    /// Requests cancellation of an in-flight query identified by `(process_id, secret_key)`.
    fn cancel_query(&self, process_id: i32, secret_key: i32) -> bool;
}

/// Per-connection context passed into [`ProtocolHandler::handle_connection`].
#[derive(Debug, Clone)]
pub struct ProtocolContext {
    /// Shared server host services.
    pub host: Arc<dyn ServerHost>,
    /// Metadata for the accepted connection.
    pub connection: ConnectionInfo,
}

/// Bidirectional byte transport passed to a [`ProtocolHandler`].
pub trait ConnectionStream: Read + Write + Send {}

impl<T: Read + Write + Send> ConnectionStream for T {}

/// Pluggable network protocol handler (for example PostgreSQL wire, Arrow Flight SQL, HTTP).
pub trait ProtocolHandler: Debug + Send + Sync {
    /// Canonical protocol name (for example `"postgres"`, `"flight-sql"`, `"http"`).
    fn name(&self) -> &'static str;

    /// Default TCP listen port for this protocol.
    fn default_port(&self) -> u16;

    /// Drives one accepted client connection until completion or fatal protocol error.
    ///
    /// # Errors
    /// Returns an error if framing, authentication, or transport I/O fails unrecoverably.
    fn handle_connection(
        &self,
        stream: Box<dyn ConnectionStream>,
        context: ProtocolContext,
    ) -> Result<()>;
}

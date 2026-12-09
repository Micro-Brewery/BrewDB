//! Protocol-agnostic server backend and wire-protocol handler contracts.
//!
//! `brew-server` owns listeners, TLS/X509 termination, database lookup, and cooperative query
//! cancellation. Concrete wire protocols (`brew-protocol-pg`, and future Arrow Flight SQL or HTTP
//! handlers) implement [`ProtocolHandler`] so adding a protocol requires zero server rewrites.

use std::fmt::Debug;
use std::io::{Read, Write};
use std::sync::Arc;

use brew_common::Result;

use crate::server::Shared;
use crate::stream::Stream;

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

/// Backend services exposed by `brew-server` to any registered [`ProtocolHandler`].
pub trait ServerBackend: Debug + Send + Sync {
    /// Lists database names currently served by this backend.
    fn database_names(&self) -> Vec<String>;

    /// Requests cancellation of an in-flight query identified by `(process_id, secret_key)`.
    fn cancel_query(&self, process_id: i32, secret_key: i32) -> bool;
}

/// Per-connection context passed into [`ProtocolHandler::handle_connection`].
#[derive(Debug, Clone)]
pub struct ProtocolContext {
    /// Shared server backend services.
    pub backend: Arc<dyn ServerBackend>,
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

    /// Drives one accepted server socket with direct access to shared server runtime state
    /// (listeners, TLS upgrade, HBA/role catalogs, session registry, and wake-pipe polling).
    ///
    /// Protocol plugins that only need a byte stream and [`ServerBackend`] inherit this default
    /// implementation forwarding into [`Self::handle_connection`].
    ///
    /// # Errors
    /// Returns an error if the protocol handler fails unrecoverably.
    fn handle_session(&self, shared: &Arc<Shared>, stream: Stream) -> Result<()> {
        let connection = connection_info(&stream);
        let context = ProtocolContext {
            backend: Arc::clone(shared) as Arc<dyn ServerBackend>,
            connection,
        };
        self.handle_connection(Box::new(stream), context)
    }
}

fn connection_info(stream: &Stream) -> ConnectionInfo {
    match stream {
        Stream::Tcp(sock) => ConnectionInfo {
            peer_addr: sock
                .peer_addr()
                .map_or_else(|_| "tcp".to_owned(), |addr| addr.to_string()),
            is_tls: false,
            database: None,
        },
        Stream::Unix(_) => ConnectionInfo {
            peer_addr: "unix".to_owned(),
            is_tls: false,
            database: None,
        },
        Stream::Tls(tls) => ConnectionInfo {
            peer_addr: tls
                .sock
                .peer_addr()
                .map_or_else(|_| "tls".to_owned(), |addr| addr.to_string()),
            is_tls: true,
            database: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;
    use std::sync::Arc;

    use super::*;
    use crate::{Config, Init, Server, Shutdown, init};

    #[derive(Debug)]
    struct CustomEchoProtocol;

    impl ProtocolHandler for CustomEchoProtocol {
        fn name(&self) -> &'static str {
            "custom-echo"
        }

        fn default_port(&self) -> u16 {
            0
        }

        fn handle_connection(
            &self,
            mut stream: Box<dyn ConnectionStream>,
            context: ProtocolContext,
        ) -> Result<()> {
            let mut dbs = context.backend.database_names();
            dbs.sort();
            let reply = format!("{}|{}\n", context.connection.peer_addr, dbs.join(","));
            let _ = stream.write_all(reply.as_bytes());
            let _ = stream.flush();
            Ok(())
        }
    }

    #[test]
    fn custom_protocol_handler_serves_connections_through_server_backend() {
        let root =
            std::env::temp_dir().join(format!("brew-server-custom-proto-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("sock")).expect("create sock dir");
        init(&root.join("data"), &Init::new("admin")).expect("init data dir");
        let mut config = Config::new(root.join("data"));
        config.port = 0;
        config.listen_addresses.clear();
        config.unix_socket_directories = root.join("sock").display().to_string();

        let handler = Arc::new(CustomEchoProtocol);
        let server = Server::start(config, Arc::clone(&handler) as Arc<dyn ProtocolHandler>)
            .expect("start server");
        let (server_end, mut client) = UnixStream::pair().expect("unix socket pair");
        handler
            .handle_session(server.shared(), Stream::Unix(server_end))
            .expect("handle session");
        let mut line = String::new();
        client.read_to_string(&mut line).expect("read reply");
        assert_eq!(line, "unix|postgres,template0,template1\n");

        server.request(Shutdown::Fast);
        server.stop().expect("stop server");
        let _ = std::fs::remove_dir_all(&root);
    }
}

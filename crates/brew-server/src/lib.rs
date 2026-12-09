//! `brew-server`: protocol-agnostic database server host.
//!
//! Owns TCP and Unix domain socket listeners, session thread pooling, `poll(2)` wake pipes,
//! TLS/X509 termination, HBA/role/database catalogs, cooperative cancellation, and pluggable
//! [`protocol::ProtocolHandler`] dispatch. Concrete wire protocols (such as PostgreSQL in
//! `brew-protocol-pg`) implement [`protocol::ProtocolHandler`] and plug into [`Server::start`].
//!
//! The crate is empty on a system that is not Unix, because it waits with `poll(2)` and listens on
//! Unix sockets.

#![cfg(unix)]

pub mod conf;
pub mod config;
pub mod crypto;
pub mod databases;
pub mod db_role_settings;
pub mod hba;
pub mod locale;
pub mod poll;
pub mod protocol;
pub mod roles;
pub mod server;
pub mod stream;
pub mod tls;
pub mod x509;

pub use config::Config;
pub use protocol::{
    ConnectionInfo, ConnectionStream, ProtocolContext, ProtocolHandler, ServerBackend,
};
pub use roles::os_user;
pub use server::{CancelSecret, Init, Server, Shutdown, init};

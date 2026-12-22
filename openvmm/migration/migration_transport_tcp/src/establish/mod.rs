// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Establishes the connections of a transport instance.
//!
//! These functions do not depend on the transport. They usually run in a
//! management process, which then sends the
//! [`TcpConnectionSet`] to the process that runs the transport. The destination
//! creates a [`MigrationListener`], and the source calls [`connect_instance`].
//!
//! The connections are neither authenticated nor encrypted. If the environment
//! needs that, the management process must authenticate the sockets before it
//! passes them on.

mod gso;
mod hello;
mod listener;
mod options;
mod system;

pub use listener::MigrationListener;
pub use system::raise_system_limits;

use futures::AsyncReadExt;
use futures::AsyncWriteExt;
use hello::HELLO_SIZE;
use hello::Hello;
use migration_transport_defs::Role;
use migration_transport_defs::tcp::ConnectionToken;
use migration_transport_defs::tcp::TcpConnectionSet;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_defs::tcp::TcpStreamTerms;
use pal_async::driver::Driver;
use pal_async::socket::PolledSocket;
use socket2::Domain;
use socket2::Protocol;
use socket2::Socket;
use socket2::Type;
use std::io;
use std::net::SocketAddr;
use thiserror::Error;

/// An error while connections are established.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum EstablishError {
    /// A socket operation failed.
    #[error("failed to {operation}")]
    Io {
        /// The operation.
        operation: &'static str,
        /// The error.
        #[source]
        error: io::Error,
    },
    /// The peer closed a connection before it was assigned to the instance. For
    /// example, it does not expect the token.
    #[error("peer closed the connection")]
    Closed,
    /// The peer does not send valid data for this purpose.
    #[error("peer does not accept migration connections")]
    InvalidHello,
    /// The peer uses another version.
    #[error("peer uses the unknown version {0}")]
    Version(u32),
    /// The nodes do not agree on the number of connections.
    #[error("number of connections differs: {local} on this node, {peer} on the peer")]
    CountMismatch {
        /// The number on this node.
        local: u32,
        /// The number on the peer.
        peer: u32,
    },
    /// The number of connections is zero.
    #[error("an instance needs at least one connection")]
    NoConnections,
    /// The system does not permit socket buffers of the requested size, and the
    /// limit cannot be raised.
    #[error("system setting net/{setting} must be at least {required}")]
    SystemLimit {
        /// The path of the setting below `/proc/sys/net`.
        setting: &'static str,
        /// The value that the buffers need.
        required: u64,
        /// Why the setting could not be read or changed.
        #[source]
        error: io::Error,
    },
    /// Another call already waits for connections with the token.
    #[error("connection token is in use")]
    TokenInUse,
}

fn io_error(operation: &'static str) -> impl FnOnce(io::Error) -> EstablishError {
    move |error| match error.kind() {
        io::ErrorKind::UnexpectedEof => EstablishError::Closed,
        _ => EstablishError::Io { operation, error },
    }
}

fn new_socket(addr: SocketAddr, limits: &TcpStreamLimits) -> Result<Socket, EstablishError> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))
        .map_err(io_error("create a socket"))?;
    options::configure(&socket, limits).map_err(io_error("set the buffer limits"))?;
    Ok(socket)
}

async fn read_hello(socket: &mut PolledSocket<Socket>) -> Result<[u8; HELLO_SIZE], EstablishError> {
    let mut bytes = [0; HELLO_SIZE];
    socket
        .read_exact(&mut bytes)
        .await
        .map_err(io_error("receive the connection hello"))?;
    Ok(bytes)
}

async fn write_hello(
    socket: &mut PolledSocket<Socket>,
    bytes: &[u8; HELLO_SIZE],
) -> Result<(), EstablishError> {
    socket
        .write_all(bytes)
        .await
        .map_err(io_error("send the connection hello"))
}

/// Combines the sockets of an instance, in order of their index.
fn connection_set(
    role: Role,
    token: ConnectionToken,
    sockets: Vec<Socket>,
    limits: &TcpStreamLimits,
) -> Result<TcpConnectionSet, EstablishError> {
    // All connections have the same options. The control frames use the first.
    let terms: TcpStreamTerms =
        options::effective_terms(&sockets[0], limits, &system::SystemSettings)
            .map_err(io_error("query the buffer limits"))?;
    if let Some((requested, actual)) = limits.receive_buffer.zip(terms.receive_backlog)
        && actual < u64::from(requested)
    {
        tracing::warn!(requested, actual, "the system limits the receive buffers");
    }
    tracing::info!(
        ?role,
        connections = sockets.len(),
        send_backlog = terms.send_backlog,
        receive_backlog = terms.receive_backlog,
        "established migration connections"
    );
    Ok(TcpConnectionSet {
        role,
        token,
        sockets,
        terms,
    })
}

/// Connects the source of a migration to a [`MigrationListener`].
///
/// `count` is the number of connections. The destination must expect the same
/// number for `token`. The function has no time limit. The caller can drop the
/// future at any time, which closes the connections.
pub async fn connect_instance(
    driver: &(impl ?Sized + Driver),
    addr: SocketAddr,
    token: ConnectionToken,
    count: u32,
    limits: &TcpStreamLimits,
) -> Result<TcpConnectionSet, EstablishError> {
    if count == 0 {
        return Err(EstablishError::NoConnections);
    }
    let connect = async |index| {
        let socket = new_socket(addr, limits)?;
        let mut socket =
            PolledSocket::new(driver, socket).map_err(io_error("register the socket"))?;
        socket
            .connect(&addr.into())
            .await
            .map_err(io_error("connect to the destination"))?;
        let hello = Hello {
            token,
            index,
            count,
        };
        write_hello(&mut socket, &hello.request()).await?;
        hello.check_reply(&read_hello(&mut socket).await?)?;
        Ok(socket.into_inner())
    };
    let sockets = futures::future::try_join_all((0..count).map(connect)).await?;
    connection_set(Role::Source, token, sockets, limits)
}

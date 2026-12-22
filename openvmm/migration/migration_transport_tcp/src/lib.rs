// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! TCP backend of the live migration data transport.
//!
//! [`TcpBackend`] transfers frames over one or more connected sockets. It
//! depends on nothing but the sockets, so it also works in a process that must
//! not create connections itself. The module [`establish`] contains the
//! functions that create the connections.

#![forbid(unsafe_code)]

pub mod establish;
mod io;
mod pace;
mod provider;
mod reader;
#[cfg(test)]
mod test_support;
mod writer;

pub use provider::TcpBackendProvider;

use async_trait::async_trait;
use io::TcpIo;
use migration_transport::ConnectionPolicy;
use migration_transport::backend::Backend;
use migration_transport::backend::BackendContext;
use migration_transport::backend::BackendDescription;
use migration_transport::backend::BackendError;
use migration_transport::backend::BackendIo;
use migration_transport::backend::BufferMemoryKind;
use migration_transport::backend::ControlPathTerms;
use migration_transport::backend::CreditOwner;
use migration_transport_defs::tcp::TcpStreamTerms;
use socket2::Socket;
use std::sync::Arc;

/// A backend that uses TCP connections.
pub struct TcpBackend {
    description: BackendDescription,
    sockets: Vec<Socket>,
}

impl TcpBackend {
    /// Creates a backend from connected sockets. The first one carries the
    /// control frames. The peer must use the same order.
    ///
    /// Panics if `sockets` is empty.
    pub fn new(
        sockets: Vec<Socket>,
        terms: TcpStreamTerms,
        connection_policy: ConnectionPolicy,
    ) -> Self {
        assert!(!sockets.is_empty(), "backend needs a connection");
        Self {
            description: describe(sockets.len() as u32, terms, connection_policy),
            sockets,
        }
    }
}

fn describe(
    connections: u32,
    terms: TcpStreamTerms,
    connection_policy: ConnectionPolicy,
) -> BackendDescription {
    BackendDescription {
        connections,
        connection_policy,
        buffered_guest_memory: true,
        direct_placement: None,
        credit_owner: CreditOwner::Transport,
        link_encryption: None,
        buffer_memory: BufferMemoryKind::Dynamic,
        max_frame_payload: u32::MAX,
        control_path: ControlPathTerms {
            send_backlog: terms.send_backlog,
            receive_backlog: terms.receive_backlog,
            uninterrupted_unit: None,
            read_ahead: reader::READ_AHEAD as u32,
        },
    }
}

#[async_trait]
impl Backend for TcpBackend {
    fn description(&self) -> &BackendDescription {
        &self.description
    }

    async fn start(
        self: Box<Self>,
        context: BackendContext,
    ) -> Result<Arc<dyn BackendIo>, BackendError> {
        Ok(Arc::new(TcpIo::start(
            self.sockets,
            self.description.connection_policy,
            context,
        )?))
    }
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the live migration data transport as a component, outside of a VM.

#![forbid(unsafe_code)]

use anyhow::Context;
use migration_transport::ConnectionPolicy;
use migration_transport::InstanceConfig;
use migration_transport::SetupError;
use migration_transport::TransportInstance;
use migration_transport::backend::Backend;
use migration_transport_defs::tcp::TcpStreamTerms;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_tcp::TcpBackend;
use std::net::Ipv4Addr;
use std::net::TcpListener;
use std::net::TcpStream;

async fn establish(
    source: (impl Backend, InstanceConfig),
    destination: (impl Backend, InstanceConfig),
) -> Result<(TransportInstance, TransportInstance), SetupError> {
    futures::try_join!(
        TransportInstance::establish(Box::new(source.0), source.1),
        TransportInstance::establish(Box::new(destination.0), destination.1),
    )
}

/// Connects a source and a destination in this process over memory.
pub async fn establish_loopback(
    loopback: &LoopbackConfig,
    source: InstanceConfig,
    destination: InstanceConfig,
) -> Result<(TransportInstance, TransportInstance), SetupError> {
    let (a, b) = LoopbackBackend::pair(loopback);
    establish((a, source), (b, destination)).await
}

/// Connects a source and a destination in this process over local TCP
/// connections.
pub async fn establish_tcp(
    connections: u32,
    source: InstanceConfig,
    destination: InstanceConfig,
) -> anyhow::Result<(TransportInstance, TransportInstance)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).context("failed to listen")?;
    let address = listener.local_addr()?;
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for _ in 0..connections {
        a.push(
            TcpStream::connect(address)
                .context("failed to connect")?
                .into(),
        );
        b.push(listener.accept().context("failed to accept")?.0.into());
    }
    let backend = |sockets| {
        let terms = TcpStreamTerms {
            send_backlog: None,
            receive_backlog: None,
        };
        TcpBackend::new(sockets, terms, ConnectionPolicy::Shared)
    };
    Ok(establish((backend(a), source), (backend(b), destination)).await?)
}

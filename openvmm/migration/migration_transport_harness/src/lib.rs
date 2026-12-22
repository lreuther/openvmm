// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the live migration data transport as a component, outside of a VM.

#![forbid(unsafe_code)]

use migration_transport::ConnectionPolicy;
use migration_transport::InstanceConfig;
use migration_transport::SetupError;
use migration_transport::TransportInstance;
use migration_transport::backend::Backend;
use migration_transport_defs::tcp::ConnectionToken;
use migration_transport_defs::tcp::TcpConnectionSet;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_tcp::TcpBackend;
use migration_transport_tcp::establish::EstablishError;
use migration_transport_tcp::establish::MigrationListener;
use migration_transport_tcp::establish::connect_instance;
use pal_async::driver::SpawnDriver;
use std::net::Ipv4Addr;
use std::sync::Arc;
use thiserror::Error;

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

/// An error while a TCP transport is set up.
#[derive(Debug, Error)]
pub enum TcpSetupError {
    /// The connections could not be established.
    #[error("failed to establish the connections")]
    Establish(#[from] EstablishError),
    /// The transport could not be set up.
    #[error("failed to set up the transport")]
    Setup(#[from] SetupError),
}

/// Connects a source and a destination in this process over local TCP
/// connections.
pub async fn establish_tcp(
    driver: Arc<dyn SpawnDriver>,
    connections: u32,
    limits: &TcpStreamLimits,
    source: InstanceConfig,
    destination: InstanceConfig,
) -> Result<(TransportInstance, TransportInstance), TcpSetupError> {
    let address = (Ipv4Addr::LOCALHOST, 0).into();
    let listener = MigrationListener::bind(driver.clone(), address, limits)?;
    let token = ConnectionToken([0; 16]);
    let (a, b) = futures::try_join!(
        connect_instance(&*driver, listener.local_addr(), token, connections, limits),
        listener.accept_instance(token, connections),
    )?;
    let backend = |connections: TcpConnectionSet| {
        TcpBackend::new(
            connections.sockets,
            connections.terms,
            ConnectionPolicy::Shared,
        )
    };
    Ok(establish((backend(a), source), (backend(b), destination)).await?)
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the live migration data transport as a component, outside of a VM.

#![forbid(unsafe_code)]

use migration_transport::InstanceConfig;
use migration_transport::SetupError;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;

/// Connects a source and a destination in this process over memory.
pub async fn establish_loopback(
    loopback: &LoopbackConfig,
    source: InstanceConfig,
    destination: InstanceConfig,
) -> Result<(TransportInstance, TransportInstance), SetupError> {
    let (a, b) = LoopbackBackend::pair(loopback);
    futures::try_join!(
        TransportInstance::establish(Box::new(a), source),
        TransportInstance::establish(Box::new(b), destination),
    )
}

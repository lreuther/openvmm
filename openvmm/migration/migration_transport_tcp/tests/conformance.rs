// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the conformance suite against the TCP backend.

#![forbid(unsafe_code)]

use migration_transport::registry::BackendParams;
use migration_transport::registry::BackendProvider;
use migration_transport::registry::BackendRegistry;
use migration_transport_conformance::BackendPair;
use migration_transport_conformance::PairParams;
use migration_transport_defs::ProviderPolicy;
use migration_transport_defs::tcp::ConnectionToken;
use migration_transport_defs::tcp::PROVIDER_ID;
use migration_transport_defs::tcp::TcpConnectionSet;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_tcp::TcpBackendProvider;
use migration_transport_tcp::establish::MigrationListener;
use migration_transport_tcp::establish::connect_instance;
use pal_async::DefaultDriver;
use std::net::Ipv4Addr;
use std::sync::Arc;
use test_with_tracing::test;

async fn pair(driver: DefaultDriver, params: PairParams) -> BackendPair {
    let limits = TcpStreamLimits::default();
    let address = (Ipv4Addr::LOCALHOST, 0).into();
    let listener = MigrationListener::bind(Arc::new(driver.clone()), address, &limits).unwrap();
    let token = ConnectionToken([7; 16]);
    let (source, destination) = futures::try_join!(
        connect_instance(
            &driver,
            listener.local_addr(),
            token,
            params.connections,
            &limits
        ),
        listener.accept_instance(token, params.connections),
    )
    .unwrap();

    let registry = BackendRegistry::new([&TcpBackendProvider as &dyn BackendProvider]);
    let create = async |connections: TcpConnectionSet| {
        let policy = ProviderPolicy::allow([PROVIDER_ID]);
        let params =
            BackendParams::new(connections.role).with_connection_policy(params.connection_policy);
        registry
            .create(connections.into(), &policy, params)
            .await
            .unwrap()
    };
    let (a, b) = (create(source).await, create(destination).await);
    // The suite can then check the bound for control frames.
    assert!(a.description().control_path.send_backlog.is_some());
    assert!(b.description().control_path.receive_backlog.is_some());
    (a, b)
}

migration_transport_conformance::backend_conformance_tests!(pair);

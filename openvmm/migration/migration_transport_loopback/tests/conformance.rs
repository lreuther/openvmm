// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the conformance suite against the loopback backend.

#![forbid(unsafe_code)]

use migration_transport_conformance::BackendPair;
use migration_transport_conformance::PairParams;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use pal_async::DefaultDriver;
use test_with_tracing::test;

async fn pair(_driver: DefaultDriver, params: PairParams) -> BackendPair {
    let (a, b) = LoopbackBackend::pair(&LoopbackConfig {
        connections: params.connections,
        connection_policy: params.connection_policy,
        ..Default::default()
    });
    (Box::new(a), Box::new(b))
}

migration_transport_conformance::backend_conformance_tests!(pair);

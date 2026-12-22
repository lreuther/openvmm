// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the conformance suite against the loopback backend.

#![forbid(unsafe_code)]

use migration_transport::PlacementOrdering;
use migration_transport_conformance::BackendPair;
use migration_transport_conformance::PairParams;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_loopback::PlacementProfile;
use pal_async::DefaultDriver;

fn pair(params: PairParams, placement: Option<PlacementProfile>) -> BackendPair {
    let (a, b) = LoopbackBackend::pair(&LoopbackConfig {
        connections: params.connections,
        connection_policy: params.connection_policy,
        placement,
        ..Default::default()
    });
    (Box::new(a), Box::new(b))
}

mod stream {
    use super::*;
    use test_with_tracing::test;

    async fn stream(_driver: DefaultDriver, params: PairParams) -> BackendPair {
        pair(params, None)
    }

    migration_transport_conformance::backend_conformance_tests!(stream);
}

mod placement {
    use super::*;
    use test_with_tracing::test;

    async fn ordered(_driver: DefaultDriver, params: PairParams) -> BackendPair {
        pair(params, Some(PlacementProfile::default()))
    }

    migration_transport_conformance::backend_conformance_tests!(ordered);
}

mod unordered_placement {
    use super::*;
    use test_with_tracing::test;

    async fn unordered(_driver: DefaultDriver, params: PairParams) -> BackendPair {
        let profile = PlacementProfile {
            ordering: PlacementOrdering::Unordered,
            ..Default::default()
        };
        pair(params, Some(profile))
    }

    // The other cases do not depend on the order.
    migration_transport_conformance::backend_conformance_tests! {
        unordered: places_guest_memory, delivers_frames_after_their_placements,
    }
}

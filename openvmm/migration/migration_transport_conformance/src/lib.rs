// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Conformance tests for backends of the live migration data transport.
//!
//! A backend crate passes a function that creates a connected pair of backends
//! to [`backend_conformance_tests!`]. The macro defines one test per rule of
//! the [backend contract](migration_transport::backend).

#![forbid(unsafe_code)]

mod cases;
mod node;

pub use cases::*;

use migration_transport::ConnectionPolicy;
use migration_transport::backend::Backend;

/// The properties of a pair of backends that a test needs.
#[derive(Debug, Copy, Clone)]
pub struct PairParams {
    /// The number of connections.
    pub connections: u32,
    /// Which frames can use connection 0.
    pub connection_policy: ConnectionPolicy,
}

/// Two connected backends that are not started.
pub type BackendPair = (Box<dyn Backend>, Box<dyn Backend>);

/// Defines the conformance tests for a backend.
///
/// The argument is the path of a function
/// `async fn(pal_async::DefaultDriver, PairParams) -> BackendPair`. The calling
/// crate needs the dependencies `pal_async` and `test_with_tracing`.
#[macro_export]
macro_rules! backend_conformance_tests {
    ($factory:path) => {
        $crate::backend_conformance_tests! {
            $factory:
            delivers_frames_of_all_sizes,
            skips_discarded_payloads,
            delivers_messages_of_many_channels_exactly_once,
            delivers_control_frames_in_order,
            control_frames_overtake_bulk_frames,
            dedicated_connection_carries_no_bulk_frames,
            cut_counts_transmitted_frames,
            reports_a_lost_peer,
            shutdown_completes_all_frames,
            flush_delivers_queued_frames,
            places_guest_memory,
            delivers_frames_after_their_placements,
            permits_match_the_receive_buffers,
            fixed_buffer_memory_is_used_again,
        }
    };
    ($factory:path: $($case:ident),* $(,)?) => {
        $(
            #[pal_async::async_test]
            async fn $case(driver: pal_async::DefaultDriver) {
                $crate::$case(&driver, async |params| $factory(driver.clone(), params).await).await
            }
        )*
    };
}

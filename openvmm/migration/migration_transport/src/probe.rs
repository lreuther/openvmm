// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Measures the round trips of control frames.
//!
//! The peer answers a `PING` immediately. Under load, the round trip contains
//! the delay by the data in both directions, so it must not exceed the sum of
//! both [bounds](crate::delay). A longer one shows that the environment does not
//! provide the service that the user assumed, or an error in the transport.

use crate::core::Core;
use crate::metrics;
use crate::stats::RoundTrips;
use migration_transport_protocol::control::ControlMessage;
use pal_async::timer::Instant;
use parking_lot::Mutex;
use std::time::Duration;

#[derive(Default)]
pub(crate) struct Probes(Mutex<State>);

#[derive(Default)]
struct State {
    nonce: u64,
    /// The last probe and its time, if the peer has not answered it.
    pending: Option<(u64, Instant)>,
    round_trips: RoundTrips,
    exceeded: u64,
}

impl Probes {
    /// Sends a probe.
    ///
    /// If one is pending already, the new one is only a sign of life for the
    /// peer, and its round trip is not measured.
    pub fn send(&self, core: &Core) {
        let nonce = {
            let mut state = self.0.lock();
            state.nonce += 1;
            let nonce = state.nonce;
            state.pending.get_or_insert((nonce, Instant::now()));
            nonce
        };
        core.control.send_urgent(&ControlMessage::Ping { nonce });
    }

    /// Returns whether the peer has not answered the last measured probe.
    pub fn is_pending(&self) -> bool {
        self.0.lock().pending.is_some()
    }

    /// Processes an answer. Returns the round trip if it was measured.
    fn answered(&self, nonce: u64, now: Instant) -> Option<Duration> {
        let mut state = self.0.lock();
        // Only the last queued `PING` is sent, so the answer to a measured one
        // can be missing. A later answer then ends its measurement without a
        // result.
        let (pending, start) = state.pending.take_if(|(pending, _)| *pending <= nonce)?;
        if pending != nonce {
            return None;
        }
        let round_trip = now.saturating_sub(start);
        state.round_trips.add(round_trip);
        Some(round_trip)
    }

    pub fn round_trips(&self) -> RoundTrips {
        self.0.lock().round_trips.clone()
    }

    /// Returns the number of round trips above the bound.
    pub fn exceeded(&self) -> u64 {
        self.0.lock().exceeded
    }
}

/// Processes a `PONG`.
pub(crate) fn on_pong(core: &Core, nonce: u64) {
    let Some(round_trip) = core.probes.answered(nonce, Instant::now()) else {
        return;
    };
    metrics::emit_round_trip(core.config.role, round_trip);
    let Some(service) = core.config.latency_probes.and_then(|probes| probes.service) else {
        return;
    };
    let bounds = crate::channel::table::delay_bounds(core);
    let limit = bounds
        .outbound
        .delay(&service.outbound)
        .zip(bounds.inbound.delay(&service.inbound))
        .map(|(outbound, inbound)| outbound.saturating_add(inbound));
    if let Some(limit) = limit
        && round_trip > limit
    {
        core.probes.0.lock().exceeded += 1;
        tracelimit::warn_ratelimited!(
            instance_id = core.config.instance_id,
            round_trip_us = round_trip.as_micros() as u64,
            limit_us = limit.as_micros() as u64,
            "control frames took longer than the bound"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn only_the_answer_to_the_measured_probe_counts() {
        let probes = Probes::default();
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let pend = |nonce| probes.0.lock().pending = Some((nonce, start));
        pend(1);
        // An answer to an older probe.
        assert_eq!(probes.answered(0, at(1)), None);
        assert!(probes.is_pending());
        assert_eq!(probes.answered(1, at(2)), Some(Duration::from_millis(2)));
        assert_eq!(probes.answered(1, at(3)), None);
        // The measured probe was replaced before it was sent.
        pend(2);
        assert_eq!(probes.answered(3, at(4)), None);
        assert!(!probes.is_pending());
        assert_eq!(probes.round_trips().count(), 1);
    }
}

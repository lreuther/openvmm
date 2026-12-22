// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Measures the round trips of control frames.
//!
//! The peer answers a `PING` immediately. Under load, the round trip contains
//! the delay by the data in both directions, so it must not exceed the sum of
//! both [bounds](crate::delay). A longer one shows that the environment does not
//! provide the service that the user assumed, or an error in the transport.
//!
//! The answer also contains what the peer has received on each connection. This
//! is the only way to detect that a connection stalled after it accepted the
//! last frame: the socket of the sender is not blocked, and the receiver does not
//! know that a frame is missing.

use crate::FatalError;
use crate::ProtocolError;
use crate::backend::BackendError;
use crate::backend::ConnectionStats;
use crate::core::Core;
use crate::metrics;
use crate::stats::RoundTrips;
use migration_transport_protocol::control::ControlError;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::ReceiveProgress;
use pal_async::timer::Instant;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::time::Duration;

#[derive(Default)]
pub(crate) struct Probes(Mutex<State>);

/// A probe that the peer has not answered.
struct Pending {
    nonce: u64,
    sent: Instant,
    /// The number of frames that were sent on each connection before.
    frames: Vec<u64>,
}

/// A connection on which frames are missing.
struct Stall {
    since: Instant,
    /// The last report of the peer.
    received: ReceiveProgress,
}

#[derive(Default)]
struct State {
    nonce: u64,
    /// The last probe, if the peer has not answered it.
    pending: Option<Pending>,
    /// When the last probe was sent.
    last: Option<Instant>,
    /// The number of frames that the peer has received on each connection.
    received: Vec<u64>,
    stalls: HashMap<usize, Stall>,
    round_trips: RoundTrips,
    exceeded: u64,
}

impl Probes {
    /// Sends a probe.
    ///
    /// If one is pending already, the new one is only a sign of life for the
    /// peer, and its round trip is not measured.
    pub fn send(&self, core: &Core) {
        let stats = core.io().connection_stats();
        let nonce = {
            let mut state = self.0.lock();
            state.nonce += 1;
            let nonce = state.nonce;
            let now = Instant::now();
            state.last = Some(now);
            state.pending.get_or_insert_with(|| Pending {
                nonce,
                sent: now,
                frames: stats.iter().map(|stats| stats.frames_sent).collect(),
            });
            nonce
        };
        core.control.send_urgent(&ControlMessage::Ping { nonce });
    }

    /// Returns whether the peer has not answered the last measured probe.
    pub fn is_pending(&self) -> bool {
        self.0.lock().pending.is_some()
    }

    /// Returns whether the peer has not confirmed all frames of a connection
    /// other than the first one, and no probe was sent for `interval`.
    pub fn is_due(&self, stats: &[ConnectionStats], interval: Duration, now: Instant) -> bool {
        let state = self.0.lock();
        let is_unconfirmed = |(connection, stats): (usize, &ConnectionStats)| {
            stats.frames_sent > state.received.get(connection).copied().unwrap_or(0)
        };
        state.pending.is_none()
            && state
                .last
                .is_none_or(|last| now.saturating_sub(last) >= interval)
            && stats.iter().enumerate().skip(1).any(is_unconfirmed)
    }

    /// Processes an answer. Returns the round trip if it was measured, and a
    /// connection that has stalled for `timeout`.
    fn answered(
        &self,
        nonce: u64,
        received: &[ReceiveProgress],
        timeout: Duration,
        now: Instant,
    ) -> Option<(Duration, Option<u32>)> {
        let mut state = self.0.lock();
        let state = &mut *state;
        // Only the last queued `PING` is sent, so the answer to a measured one
        // can be missing. A later answer then ends its measurement without a
        // result.
        let pending = state
            .pending
            .take_if(|pending| pending.nonce <= nonce)
            .filter(|pending| pending.nonce == nonce)?;
        let round_trip = now.saturating_sub(pending.sent);
        state.round_trips.add(round_trip);

        state.received.clear();
        let mut stalled = None;
        for (connection, (&received, &sent)) in received.iter().zip(&pending.frames).enumerate() {
            state.received.push(received.frames.get());
            if received.frames.get() >= sent {
                state.stalls.remove(&connection);
                continue;
            }
            let new = Stall {
                since: now,
                received,
            };
            let stall = state.stalls.entry(connection).or_insert(new);
            if stall.received != received {
                *stall = Stall {
                    since: now,
                    received,
                };
            } else if now.saturating_sub(stall.since) >= timeout {
                stalled.get_or_insert(connection as u32);
            }
        }
        Some((round_trip, stalled))
    }

    pub fn round_trips(&self) -> RoundTrips {
        self.0.lock().round_trips.clone()
    }

    /// Returns the number of round trips above the bound.
    pub fn exceeded(&self) -> u64 {
        self.0.lock().exceeded
    }
}

/// Returns the payload of a `PONG` for the connections of this node.
pub(crate) fn receive_progress(stats: &[ConnectionStats]) -> Vec<ReceiveProgress> {
    stats
        .iter()
        .map(|stats| ReceiveProgress {
            frames: stats.frames_received.into(),
            activity: activity(stats).into(),
        })
        .collect()
}

/// Returns a value that changes whenever a connection receives data.
pub(crate) fn activity(stats: &ConnectionStats) -> u64 {
    // A large frame counts only when it is complete, but its parts need several
    // calls.
    stats.frames_received + stats.receive_calls
}

/// Processes a `PONG`.
pub(crate) fn on_pong(
    core: &Core,
    nonce: u64,
    received: &[ReceiveProgress],
) -> Result<(), ProtocolError> {
    if received.len() != core.negotiated().connections as usize {
        return Err(ProtocolError::Control(ControlError::InvalidValue {
            field: "connection count",
            value: received.len() as u64,
        }));
    }
    let timeout = core.monitor.get().progress;
    let answer = core
        .probes
        .answered(nonce, received, timeout, Instant::now());
    let Some((round_trip, stalled)) = answer else {
        return Ok(());
    };
    if let Some(connection) = stalled {
        core.fail(FatalError::Backend(BackendError::ProgressTimeout {
            connection,
            timeout,
        }));
        return Ok(());
    }
    check_round_trip(core, round_trip);
    Ok(())
}

fn check_round_trip(core: &Core, round_trip: Duration) {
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
        let pend = |nonce| pend(&probes, nonce, start, &[]);
        let answered = |nonce, now| {
            let (round_trip, stalled) = probes.answered(nonce, &[], Duration::ZERO, now)?;
            assert_eq!(stalled, None);
            Some(round_trip)
        };
        pend(1);
        // An answer to an older probe.
        assert_eq!(answered(0, at(1)), None);
        assert!(probes.is_pending());
        assert_eq!(answered(1, at(2)), Some(Duration::from_millis(2)));
        assert_eq!(answered(1, at(3)), None);
        // The measured probe was replaced before it was sent.
        pend(2);
        assert_eq!(answered(3, at(4)), None);
        assert!(!probes.is_pending());
        assert_eq!(probes.round_trips().count(), 1);
    }

    fn pend(probes: &Probes, nonce: u64, sent: Instant, frames: &[u64]) {
        probes.0.lock().pending = Some(Pending {
            nonce,
            sent,
            frames: frames.to_vec(),
        });
    }

    #[test]
    fn a_connection_is_stalled_if_the_peer_reports_no_progress() {
        const TIMEOUT: Duration = Duration::from_millis(100);
        let probes = Probes::default();
        let start = Instant::now();
        let mut nonce = 0;
        // Each step is a probe with the number of frames that were sent, and the
        // answer with what arrived.
        let mut probe = |ms, sent: u64, (frames, activity): (u64, u64)| {
            nonce += 1;
            let now = start + Duration::from_millis(ms);
            pend(&probes, nonce, now, &[1, sent]);
            let received = [(1, 1), (frames, activity)].map(|(frames, activity)| ReceiveProgress {
                frames: u64::into(frames),
                activity: u64::into(activity),
            });
            probes.answered(nonce, &received, TIMEOUT, now).unwrap().1
        };
        // Everything arrived, or arrives while the probe is on its way.
        assert_eq!(probe(0, 5, (5, 9)), None);
        assert_eq!(probe(500, 5, (6, 10)), None);
        // A part of a large frame arrives from time to time.
        for step in 0..5 {
            assert_eq!(probe(1000 + step * 99, 7, (6, 11 + step)), None);
        }
        // Nothing arrives.
        assert_eq!(probe(1495, 7, (6, 15)), None);
        assert_eq!(probe(1496, 9, (6, 15)), Some(1));
        // The missing frames arrive late.
        assert_eq!(probe(1600, 9, (9, 20)), None);
        assert_eq!(probe(1800, 10, (9, 20)), None);
        assert_eq!(probe(1899, 10, (9, 20)), None);
        assert_eq!(probe(1900, 10, (9, 20)), Some(1));
    }
}

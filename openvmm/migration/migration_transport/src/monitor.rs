// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Detects that the peer, a connection or an abort makes no progress.
//!
//! One task looks at counters several times per timeout. The code that sends
//! and receives frames only counts, so the detection costs it nothing.

use crate::ChannelId;
use crate::FailureDetection;
use crate::FatalError;
use crate::backend::BackendError;
use crate::backend::BackendIo;
use crate::backend::ConnectionStats;
use crate::channel::abort;
use crate::channel::table;
use crate::core::Core;
use crate::wake::WakeList;
use migration_transport_protocol::control::ControlMessage;
use pal_async::timer::Instant;
use pal_async::timer::PolledTimer;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::poll_fn;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

/// The number of checks within the shortest timeout. A failure is detected at
/// most this fraction of the timeout too late.
const CHECKS_PER_TIMEOUT: u32 = 4;

const MIN_CHECK_INTERVAL: Duration = Duration::from_millis(1);

/// The current settings of the monitor.
pub(crate) struct MonitorSettings(Mutex<State>);

struct State {
    detection: FailureDetection,
    changed: bool,
    waker: Option<Waker>,
}

impl MonitorSettings {
    pub fn new(detection: FailureDetection) -> Self {
        Self(Mutex::new(State {
            detection,
            changed: false,
            waker: None,
        }))
    }

    pub fn set(&self, detection: FailureDetection) {
        let mut wakes = WakeList::new();
        let mut state = self.0.lock();
        state.detection = detection;
        state.changed = true;
        wakes.extend(state.waker.take());
    }
}

/// A value and the time of its last change.
struct Watch<T> {
    value: T,
    since: Instant,
}

impl<T: PartialEq> Watch<T> {
    fn new(value: T, now: Instant) -> Self {
        Self { value, since: now }
    }

    /// Returns how long the value has not changed.
    fn update(&mut self, value: T, now: Instant) -> Duration {
        if self.value != value {
            *self = Self::new(value, now);
        }
        now.saturating_sub(self.since)
    }
}

struct Monitor<'a> {
    core: &'a Core,
    io: &'a dyn BackendIo,
    /// The amount of received data.
    received: Watch<u64>,
    /// When the last probe was sent, if nothing arrived since then.
    probed: Option<Instant>,
    nonce: u64,
    /// The amount of sent data per connection.
    sent: Vec<Watch<u64>>,
    /// The first missing message of each channel that has received later ones.
    gaps: HashMap<ChannelId, Watch<u64>>,
}

/// Checks an active instance until it is cancelled or the instance fails.
pub(crate) async fn run(core: &Core, io: &dyn BackendIo) {
    let start = Instant::now();
    let mut monitor = Monitor {
        core,
        io,
        received: Watch::new(0, start),
        probed: None,
        nonce: 0,
        sent: Vec::new(),
        gaps: HashMap::new(),
    };
    let mut timer = PolledTimer::new(&*core.driver);
    loop {
        let detection = {
            let mut state = core.monitor.0.lock();
            state.changed = false;
            state.detection
        };
        if let Err(error) = monitor.check(&detection, Instant::now()) {
            core.fail(error);
            return;
        }
        let interval = detection
            .ping_interval
            .min(detection.progress)
            .min(core.config.timeouts.abort)
            / CHECKS_PER_TIMEOUT;
        let next = Instant::now().saturating_add(interval.max(MIN_CHECK_INTERVAL));
        poll_fn(|cx| {
            let mut state = core.monitor.0.lock();
            if state.changed {
                return Poll::Ready(());
            }
            state.waker = Some(cx.waker().clone());
            drop(state);
            timer.poll_until(cx, next).map(drop)
        })
        .await;
    }
}

/// Returns a value that changes whenever a connection receives data.
fn received(stats: &ConnectionStats) -> u64 {
    // A large frame counts only when it is complete, but its parts need several
    // calls.
    stats.frames_received + stats.receive_calls
}

impl Monitor<'_> {
    fn check(&mut self, detection: &FailureDetection, now: Instant) -> Result<(), FatalError> {
        let stats = self.io.connection_stats();
        self.check_liveness(detection, &stats, now)?;
        self.check_connections(detection.progress, &stats, now)?;
        self.check_gaps(detection.progress, now)?;
        let timeout = self.core.config.timeouts.abort;
        if abort::is_overdue(self.core, timeout, now) {
            return Err(FatalError::AbortTimeout(timeout));
        }
        Ok(())
    }

    /// Checks that the peer sends anything, and asks it to if necessary.
    fn check_liveness(
        &mut self,
        detection: &FailureDetection,
        stats: &[ConnectionStats],
        now: Instant,
    ) -> Result<(), FatalError> {
        let silence = self.received.update(stats.iter().map(received).sum(), now);
        if silence >= detection.liveness {
            return Err(FatalError::LivenessTimeout(detection.liveness));
        }
        if silence < detection.ping_interval {
            self.probed = None;
        } else if self
            .probed
            .is_none_or(|probed| now.saturating_sub(probed) >= detection.ping_interval)
        {
            self.probed = Some(now);
            self.nonce += 1;
            self.core
                .control
                .send_urgent(&ControlMessage::Ping { nonce: self.nonce });
        }
        Ok(())
    }

    /// Checks that each connection with data to send makes progress. The answers
    /// to probes prove this only for the first connection.
    fn check_connections(
        &mut self,
        timeout: Duration,
        stats: &[ConnectionStats],
        now: Instant,
    ) -> Result<(), FatalError> {
        self.sent.resize_with(stats.len(), || Watch::new(0, now));
        for ((connection, stats), sent) in (0..).zip(stats).zip(&mut self.sent) {
            if !stats.is_blocked {
                sent.since = now;
            }
            if sent.update(stats.bytes_sent, now) >= timeout {
                return Err(FatalError::Backend(BackendError::ProgressTimeout {
                    connection,
                    timeout,
                }));
            }
        }
        Ok(())
    }

    /// Checks that no message is missing for long after later ones arrived.
    fn check_gaps(&mut self, timeout: Duration, now: Instant) -> Result<(), FatalError> {
        let gaps = table::gaps(self.core);
        self.gaps
            .retain(|id, _| gaps.iter().any(|(channel, _)| channel == id));
        for (channel, sequence) in gaps {
            let gap = self
                .gaps
                .entry(channel)
                .or_insert_with(|| Watch::new(sequence, now));
            if gap.update(sequence, now) >= timeout {
                return Err(FatalError::GapTimeout { channel, timeout });
            }
        }
        Ok(())
    }
}

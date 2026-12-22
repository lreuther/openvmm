// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Work that repeats in each metrics interval.
//!
//! The metrics are `tracing` events with the target `migration_transport::metrics`
//! and the level `DEBUG`. The prefixes of their fields are those of the
//! `MetricsLayer` of `tracing-opentelemetry`:
//!
//! - `monotonic_counter`: the increase since the last event.
//! - `gauge`: the current value.
//! - `histogram`: one measurement.
//!
//! All other fields are attributes, which have few different values. The span of
//! an event contains the ID of the instance.

use crate::ChannelKey;
use crate::ChannelStats;
use crate::CompressionStats;
use crate::Role;
use crate::TrafficClass;
use crate::backend::BackendIo;
use crate::backend::ConnectionStats;
use crate::channel::table;
use crate::core::Core;
use crate::stats::Rates;
use pal_async::timer::Instant;
use pal_async::timer::PolledTimer;
use parking_lot::Mutex;
use std::time::Duration;

const TARGET: &str = "migration_transport::metrics";

/// Emits a metrics event.
macro_rules! metrics {
    ($($fields:tt)*) => {
        tracing::debug!(target: TARGET, $($fields)*)
    };
}

/// The values of an instance in the last events.
#[derive(Default)]
pub(crate) struct Reported(Mutex<InstanceValues>);

#[derive(Default)]
struct InstanceValues {
    connections: Vec<ConnectionStats>,
    control_delay_exceeded: u64,
    compression: CompressionStats,
}

/// Updates the rates of all channels and connections, and emits metrics, until
/// it is cancelled.
pub(crate) async fn run(core: &Core, io: &dyn BackendIo) {
    let mut timer = PolledTimer::new(&*core.driver);
    let mut next = Instant::now();
    loop {
        let now = Instant::now();
        let channels = core.table.lock().channels();
        for channel in channels {
            channel.counters().update_rates(now);
        }
        for (rates, stats) in core.connection_rates.iter().zip(io.connection_stats()) {
            Rates::update(rates, stats.bytes_sent, stats.bytes_received, now);
        }
        emit(core, io);
        next = next
            .saturating_add(core.config.timeouts.metrics_interval)
            .max(now);
        timer.sleep_until(next).await;
    }
}

/// Emits the metrics of an instance and its channels.
pub(crate) fn emit(core: &Core, io: &dyn BackendIo) {
    let channels = core.table.lock().channels();
    for channel in &channels {
        channel.emit_metrics();
    }

    let role = role_name(core.config.role);
    let stats = io.connection_stats();
    let exceeded = core.probes.exceeded();
    let compression = core.codec.get().map(|codec| codec.stats());
    let last = std::mem::replace(
        &mut *core.reported.0.lock(),
        InstanceValues {
            connections: stats.clone(),
            control_delay_exceeded: exceeded,
            compression: compression.unwrap_or_default(),
        },
    );
    let (_, buffer_memory) = table::usage(core);
    metrics!(
        role,
        gauge.migration_transport.open_channels = channels.len() as u64,
        gauge.migration_transport.buffer_memory_bytes = buffer_memory,
        monotonic_counter
            .migration_transport
            .control_delay_bound_exceeded = exceeded - last.control_delay_exceeded,
    );
    if let Some(now) = compression {
        let last = last.compression;
        metrics!(
            role,
            monotonic_counter
                .migration_transport
                .compression_content_bytes = now.content_bytes - last.content_bytes,
            monotonic_counter
                .migration_transport
                .compression_encoded_bytes = now.encoded_bytes - last.encoded_bytes,
        );
    }
    let bounds = table::delay_bounds(core);
    for (direction, bound) in [("outbound", bounds.outbound), ("inbound", bounds.inbound)] {
        if let Some(bytes) = bound.total_bytes() {
            metrics!(
                role,
                direction,
                gauge.migration_transport.control_delay_bound_bytes = bytes,
            );
        }
    }
    for (connection, now) in stats.iter().enumerate() {
        let last = last.connections.get(connection).copied();
        emit_connection(role, connection as u64, now, &last.unwrap_or_default());
    }
}

fn emit_connection(
    role: &'static str,
    connection: u64,
    now: &ConnectionStats,
    last: &ConnectionStats,
) {
    metrics!(
        role,
        connection,
        monotonic_counter.migration_transport.connection_bytes_sent =
            now.bytes_sent - last.bytes_sent,
        monotonic_counter
            .migration_transport
            .connection_bytes_received = now.bytes_received - last.bytes_received,
        monotonic_counter.migration_transport.connection_frames_sent =
            now.frames_sent - last.frames_sent,
        monotonic_counter
            .migration_transport
            .connection_frames_received = now.frames_received - last.frames_received,
        monotonic_counter.migration_transport.connection_send_calls =
            now.send_calls - last.send_calls,
        monotonic_counter
            .migration_transport
            .connection_receive_calls = now.receive_calls - last.receive_calls,
        monotonic_counter
            .migration_transport
            .connection_guest_bytes_copied = now.guest_bytes_copied - last.guest_bytes_copied,
        monotonic_counter
            .migration_transport
            .connection_write_blocked_us = micros(now.write_blocked) - micros(last.write_blocked),
    );
}

/// Emits the metrics of a channel, if anything changed since the last call.
///
/// `stats` is called under a lock, so that the values never decrease.
pub(crate) fn emit_channel(
    role: Role,
    key: &ChannelKey,
    class: TrafficClass,
    reported: &Mutex<ChannelStats>,
    stats: impl FnOnce() -> ChannelStats,
) {
    let (now, last) = {
        let mut reported = reported.lock();
        // The rates follow from the counters, and the window is constant.
        let now = ChannelStats {
            window: 0,
            send_rate: 0,
            receive_rate: 0,
            ..stats()
        };
        (now, std::mem::replace(&mut *reported, now))
    };
    if now == last && now.outstanding == 0 {
        return;
    }
    let messages_sent = now.messages_sent - last.messages_sent;
    // The time that all sends together waited in this interval.
    let wait = |now, last| {
        let wait = micros(now) - micros(last);
        (messages_sent != 0 || wait != 0).then_some(wait)
    };
    metrics!(
        role = role_name(role),
        channel = key.as_str(),
        class = class_name(class),
        monotonic_counter.migration_transport.messages_sent = messages_sent,
        monotonic_counter.migration_transport.content_bytes_sent =
            now.content_bytes_sent - last.content_bytes_sent,
        monotonic_counter.migration_transport.wire_bytes_sent =
            now.wire_bytes_sent - last.wire_bytes_sent,
        monotonic_counter.migration_transport.messages_received =
            now.messages_received - last.messages_received,
        monotonic_counter.migration_transport.content_bytes_received =
            now.content_bytes_received - last.content_bytes_received,
        monotonic_counter.migration_transport.wire_bytes_received =
            now.wire_bytes_received - last.wire_bytes_received,
        monotonic_counter
            .migration_transport
            .messages_received_out_of_order =
            now.received_out_of_order - last.received_out_of_order,
        monotonic_counter.migration_transport.acks_sent = now.acks_sent - last.acks_sent,
        monotonic_counter.migration_transport.acks_received =
            now.acks_received - last.acks_received,
        histogram.migration_transport.credit_wait_us = wait(now.credit_wait, last.credit_wait),
        histogram.migration_transport.generation_wait_us =
            wait(now.generation_wait, last.generation_wait),
        gauge.migration_transport.outstanding_messages = now.outstanding,
    );
}

/// Emits the round trip of a control frame.
pub(crate) fn emit_round_trip(role: Role, round_trip: Duration) {
    metrics!(
        role = role_name(role),
        histogram.migration_transport.control_rtt_us = micros(round_trip),
    );
}

fn micros(time: Duration) -> u64 {
    time.as_micros() as u64
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::Source => "source",
        Role::Destination => "destination",
    }
}

fn class_name(class: TrafficClass) -> &'static str {
    match class {
        TrafficClass::Control => "control",
        TrafficClass::Bulk => "bulk",
    }
}

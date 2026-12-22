// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The control delay bound.
//!
//! Bulk data can delay control frames, because they share a connection. The
//! bound states how many bytes the reader of the receiving node processes at
//! most, from the request to send a control frame until it has read the frame.
//! It depends only on the configuration: a writer finishes at most one unit
//! before it sends the control frame, socket options limit what the kernel
//! holds, and the buffers for control frames limit how many of them can be
//! ahead.

use crate::ChannelId;
use crate::ConnectionPolicy;
use crate::TrafficClass;
use crate::control::MAX_FRAMES_AHEAD;
use inspect::Inspect;
use migration_transport_protocol::MAX_CONTROL_PAYLOAD;
use migration_transport_protocol::block::BlockSize;
use migration_transport_protocol::capability::ControlPath;
use migration_transport_protocol::extension::MAX_EXTENSION_BYTES;
use migration_transport_protocol::header::FRAME_HEADER_SIZE;
use std::time::Duration;

/// The largest size of the parts of a frame before its payload.
const MAX_HEAD: u64 = (FRAME_HEADER_SIZE + MAX_EXTENSION_BYTES) as u64;

/// The largest size of a control frame.
const MAX_CONTROL_FRAME: u64 = MAX_HEAD + MAX_CONTROL_PAYLOAD as u64;

/// The parts of the control delay bound for one direction, in bytes.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Inspect)]
#[inspect(extra = "ControlDelayBound::inspect_total")]
#[non_exhaustive]
pub struct ControlDelayBound {
    /// The connection that carries the control frames.
    pub connection: u32,
    /// Control frames that were requested earlier, and the frame itself.
    pub control_queue: u64,
    /// The unit that the connection sends when the frame is requested.
    pub unit_in_progress: u64,
    /// The channel that determines `unit_in_progress`, or `None` if a group of
    /// small frames does.
    pub largest_channel: Option<ChannelId>,
    /// A frame of a `Control`-class channel that can be sent before the control
    /// frame, so that control frames cannot starve these channels.
    pub control_class_frame: u64,
    /// Unsent bytes in the kernel of the sender, or `None` if there is no
    /// configured maximum.
    pub send_backlog: Option<u64>,
    /// Bytes in flight and unread, or `None` if there is no configured maximum.
    pub receive_backlog: Option<u64>,
    /// Bytes that the receiver has read, but not processed.
    pub read_ahead: u64,
    /// Whether bulk frames use the connection.
    pub bulk_shares_connection: bool,
}

/// What an environment guarantees for a connection. The transport cannot
/// guarantee a rate itself.
///
/// While data waits, the receiver processes at least `rate * (t - latency)`
/// bytes in each interval of the length `t`.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ServiceGuarantee {
    /// The rate, in bytes per second.
    pub rate: u64,
    /// The delay before the rate is reached, including the time to process
    /// control frames.
    pub latency: Duration,
}

impl ControlDelayBound {
    /// Returns the bound in bytes, or `None` if a part has no configured
    /// maximum.
    pub fn total_bytes(&self) -> Option<u64> {
        let shared = self.shared_bytes()?;
        Some(shared.saturating_add(self.control_queue + self.control_class_frame))
    }

    fn inspect_total(&self, resp: &mut inspect::Response<'_>) {
        resp.field("total", self.total_bytes());
    }

    fn shared_bytes(&self) -> Option<u64> {
        // The peer reports some of the values, so the sum can be arbitrary.
        Some(
            self.unit_in_progress
                .saturating_add(self.send_backlog?)
                .saturating_add(self.receive_backlog?)
                .saturating_add(self.read_ahead),
        )
    }

    /// Returns the part of the bound that can be bulk data.
    pub fn bulk_bytes(&self) -> Option<u64> {
        if self.bulk_shares_connection {
            self.shared_bytes()
        } else {
            Some(0)
        }
    }

    /// Returns the bound for a message of a `Control`-class channel, in bytes.
    ///
    /// `earlier` is the number of messages of such channels that wait already.
    /// It is at most the sum of the windows and response buffers of these
    /// channels. The bound assumes that control frames use every opportunity.
    pub fn control_class_bytes(&self, earlier: u64) -> Option<u64> {
        let queues = self.control_class_frame + self.control_queue;
        let shared = self.shared_bytes()?;
        Some(shared.saturating_add(earlier.saturating_add(1).saturating_mul(queues)))
    }

    /// Returns the longest delay of a control frame.
    pub fn delay(&self, service: &ServiceGuarantee) -> Option<Duration> {
        let nanos =
            u128::from(self.total_bytes()?) * 1_000_000_000 / u128::from(service.rate.max(1));
        let transfer = Duration::from_nanos(nanos.try_into().unwrap_or(u64::MAX));
        Some(service.latency.saturating_add(transfer))
    }

    /// Returns the largest bound in bytes that keeps the delay within `budget`.
    ///
    /// The result is a value for
    /// [`InstanceLimits::control_delay_limit`](crate::InstanceLimits::control_delay_limit).
    pub fn limit_for(budget: Duration, service: &ServiceGuarantee) -> u64 {
        let nanos = budget.saturating_sub(service.latency).as_nanos();
        let bytes = nanos * u128::from(service.rate) / 1_000_000_000;
        bytes.try_into().unwrap_or(u64::MAX)
    }
}

/// The control delay bounds of an instance.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Inspect)]
pub struct ControlDelayBounds {
    /// The bound for control frames of this node.
    pub outbound: ControlDelayBound,
    /// The bound for control frames of the peer.
    pub inbound: ControlDelayBound,
}

/// What a channel contributes to the bound of a direction.
#[derive(Debug, Copy, Clone)]
pub(crate) struct ChannelTerms {
    /// The ID, or `None` if the channel does not have one yet.
    pub id: Option<ChannelId>,
    pub class: TrafficClass,
    /// The size of the receive buffers. It limits the messages and responses.
    pub buffer_size: u32,
}

impl ChannelTerms {
    /// Returns the size of the largest frame on the wire.
    fn largest_frame(&self, compression: Option<BlockSize>) -> u64 {
        // Every message of a bulk channel can be compressed, because each one
        // can override the setting. Blocks that do not shrink are sent as they
        // are.
        let layout = match compression {
            Some(block_size) if self.class == TrafficClass::Bulk => {
                block_size.prefix_len(self.buffer_size)
            }
            _ => 0,
        };
        MAX_HEAD + u64::from(self.buffer_size) + layout
    }
}

/// Checks a bound against a limit. Returns the bound if it is too large or
/// unknown.
pub(crate) fn check(bound: &ControlDelayBound, limit: u64) -> Result<(), Option<u64>> {
    match bound.total_bytes() {
        Some(bytes) if bytes <= limit => Ok(()),
        bytes => Err(bytes),
    }
}

/// Computes the bound for one direction. Both nodes get the same result.
pub(crate) fn bound(
    sender: &ControlPath,
    receiver: &ControlPath,
    compression: Option<BlockSize>,
    channels: impl IntoIterator<Item = ChannelTerms>,
) -> ControlDelayBound {
    let bulk_shares_connection = sender.connection_policy == ConnectionPolicy::Shared;
    let mut bound = ControlDelayBound {
        connection: 0,
        control_queue: (u64::from(sender.control_buffers)
            + u64::from(sender.max_control_calls)
            + u64::from(MAX_FRAMES_AHEAD))
            * MAX_CONTROL_FRAME,
        unit_in_progress: sender.coalescing_limit.into(),
        largest_channel: None,
        control_class_frame: 0,
        send_backlog: sender.send_backlog,
        receive_backlog: receiver.receive_backlog,
        read_ahead: receiver.read_ahead.into(),
        bulk_shares_connection,
    };
    for channel in channels {
        let frame = channel.largest_frame(compression);
        if channel.class == TrafficClass::Control {
            bound.control_class_frame = bound.control_class_frame.max(frame);
        } else if !bulk_shares_connection {
            continue;
        }
        if frame > bound.unit_in_progress {
            bound.unit_in_progress = frame;
            bound.largest_channel = channel.id;
        }
    }
    if let Some(unit) = sender.uninterrupted_unit
        && unit < bound.unit_in_progress
    {
        bound.unit_in_progress = unit;
        bound.largest_channel = None;
    }
    bound
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;

    fn path(send: Option<u64>, receive: Option<u64>) -> ControlPath {
        ControlPath {
            send_backlog: send,
            receive_backlog: receive,
            uninterrupted_unit: None,
            control_delay_limit: None,
            read_ahead: 64 * KIB as u32,
            control_buffers: 32,
            max_control_calls: 32,
            coalescing_limit: 64 * KIB as u32,
            connection_policy: ConnectionPolicy::Shared,
        }
    }

    fn channel(id: u32, class: TrafficClass, buffer_size: u64) -> ChannelTerms {
        ChannelTerms {
            id: Some(ChannelId(id)),
            class,
            buffer_size: buffer_size as u32,
        }
    }

    fn block_size() -> Option<BlockSize> {
        Some(BlockSize::new(64 * KIB as u32).unwrap())
    }

    /// Computes a bound with a `Control`-class channel and a bulk channel.
    fn example(path: &ControlPath, largest_buffer: u64) -> ControlDelayBound {
        let channels = [
            channel(1, TrafficClass::Control, 16 * KIB),
            channel(2, TrafficClass::Bulk, largest_buffer),
        ];
        bound(path, path, block_size(), channels)
    }

    #[test]
    fn worked_examples() {
        const LINUX_SEND: Option<u64> = Some((128 + 512) * KIB);
        const DEFAULT: Option<u64> = Some(4 * MIB);
        const FIFTY_GBPS: ServiceGuarantee = ServiceGuarantee {
            rate: 50_000_000_000 / 8,
            latency: Duration::ZERO,
        };
        for (send, receive, buffer, unit, total, micros) in [
            (LINUX_SEND, DEFAULT, MIB, 1_049_040, 6_290_064, 1006),
            (LINUX_SEND, DEFAULT, 4 * MIB, 4_195_152, 9_436_176, 1509),
            (LINUX_SEND, DEFAULT, 16 * MIB, 16_779_600, 22_020_624, 3523),
            (
                LINUX_SEND,
                Some(32 * MIB),
                4 * MIB,
                4_195_152,
                38_796_304,
                6207,
            ),
            (
                Some(192 * KIB),
                Some(2 * MIB),
                MIB,
                1_049_040,
                3_734_160,
                597,
            ),
            (DEFAULT, DEFAULT, 4 * MIB, 4_195_152, 12_975_120, 2076),
            (
                DEFAULT,
                Some(65_535 * 256),
                4 * MIB,
                4_195_152,
                25_557_776,
                4089,
            ),
        ] {
            let bound = example(&path(send, receive), buffer);
            assert_eq!(bound.control_queue, 309_120);
            assert_eq!(bound.control_class_frame, 16_704);
            assert_eq!(bound.unit_in_progress, unit);
            assert_eq!(bound.largest_channel, Some(ChannelId(2)));
            assert_eq!(bound.total_bytes(), Some(total));
            assert_eq!(bound.bulk_bytes(), Some(total - 309_120 - 16_704));
            assert_eq!(bound.delay(&FIFTY_GBPS).unwrap().as_micros(), micros);
        }
        // A window of 8 messages and 2 response buffers.
        let bound = example(&path(LINUX_SEND, DEFAULT), 4 * MIB);
        assert_eq!(bound.control_class_bytes(10), Some(12_694_416));

        // Without a maximum for the send buffer, there is no bound.
        let bound = example(&path(None, DEFAULT), 4 * MIB);
        assert_eq!(bound.total_bytes(), None);
        assert_eq!(bound.delay(&FIFTY_GBPS), None);

        let mut dedicated = path(LINUX_SEND, DEFAULT);
        dedicated.connection_policy = ConnectionPolicy::DedicatedControl;
        let bound = example(&dedicated, 4 * MIB);
        assert_eq!(bound.unit_in_progress, 65_536);
        assert_eq!(bound.largest_channel, None);
        assert_eq!(bound.total_bytes(), Some(5_306_560));
        assert_eq!(bound.bulk_bytes(), Some(0));
    }

    #[test]
    fn only_the_largest_channel_counts() {
        let path = path(Some(0), Some(0));
        let large = channel(1, TrafficClass::Bulk, MIB);
        let one = bound(&path, &path, None, [large]);
        assert_eq!(one.unit_in_progress, MIB + 320);
        let small = (2..100).map(|id| channel(id, TrafficClass::Bulk, MIB));
        let many = bound(&path, &path, None, [large].into_iter().chain(small));
        assert_eq!(one, many);
        // Without compression, there is no layout.
        assert!(bound(&path, &path, block_size(), [large]).unit_in_progress > MIB + 320);
    }

    #[test]
    fn each_node_contributes_its_side() {
        let mut sender = path(Some(1), Some(2));
        let mut receiver = path(Some(3), Some(4));
        receiver.read_ahead = 5;
        receiver.control_buffers = 1000;
        receiver.connection_policy = ConnectionPolicy::DedicatedControl;
        let result = bound(&sender, &receiver, None, []);
        assert_eq!(
            (result.send_backlog, result.receive_backlog),
            (Some(1), Some(4))
        );
        assert_eq!(result.read_ahead, 5);
        assert_eq!(result.control_queue, 309_120);
        assert!(result.bulk_shares_connection);
        // A sender that divides frames is not limited by their size.
        sender.uninterrupted_unit = Some(16 * KIB);
        let result = bound(
            &sender,
            &receiver,
            None,
            [channel(1, TrafficClass::Bulk, MIB)],
        );
        assert_eq!(result.unit_in_progress, 16 * KIB);
        assert_eq!(result.largest_channel, None);
    }

    #[test]
    fn limit_matches_the_delay() {
        let service = ServiceGuarantee {
            rate: 1_000_000_000,
            latency: Duration::from_micros(300),
        };
        let budget = Duration::from_millis(2);
        assert_eq!(ControlDelayBound::limit_for(budget, &service), 1_700_000);
        assert_eq!(
            ControlDelayBound::limit_for(Duration::from_micros(200), &service),
            0
        );
        let mut bound = example(&path(Some(0), Some(0)), KIB);
        bound.control_queue = 1_700_000 - bound.control_class_frame - 2 * 64 * KIB;
        assert_eq!(bound.total_bytes(), Some(1_700_000));
        assert_eq!(bound.delay(&service), Some(budget));
    }

    #[test]
    fn values_of_the_peer_do_not_overflow() {
        let path = path(Some(u64::MAX - 1), Some(u64::MAX - 1));
        let bound = example(&path, 16 * MIB);
        assert_eq!(bound.total_bytes(), Some(u64::MAX));
        assert_eq!(bound.control_class_bytes(u64::MAX), Some(u64::MAX));
        assert!(check(&bound, u64::MAX - 1).is_err());
        let service = ServiceGuarantee {
            rate: 0,
            latency: Duration::MAX,
        };
        assert_eq!(bound.delay(&service), Some(Duration::MAX));
    }
}

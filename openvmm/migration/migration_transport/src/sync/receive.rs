// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The receiving side of a channel.

use crate::ChannelViolation;
use crate::TransportError;
use crate::wake::WakeList;
use inspect::Inspect;
use migration_transport_protocol::control::CloseMode;
use pal_async::timer::Instant;
use std::collections::VecDeque;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

/// A received message. `B` is the type of its buffer.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Arrival<B> {
    pub sequence: u64,
    pub generation: u64,
    pub is_request: bool,
    /// The sender wants an immediate acknowledgement.
    pub force_ack: bool,
    /// The sender used its last credit.
    pub credit_exhausted: bool,
    pub len: usize,
    pub buffer: B,
}

/// When to send an acknowledgement.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) enum AckTime {
    /// There is nothing to report.
    Never,
    At(Instant),
    Now,
}

/// How often a channel acknowledges.
#[derive(Debug, Copy, Clone)]
pub(crate) struct AckRule {
    pub max_pending: u64,
    pub max_delay: Duration,
}

/// The configuration of the receiving side.
#[derive(Debug, Copy, Clone)]
pub(crate) struct ReceiveRule {
    pub window: u32,
    pub in_order: bool,
    pub ack: AckRule,
}

/// A message inside the window.
struct Slot<B> {
    status: SlotStatus,
    generation: u64,
    /// A message that waits for its turn. Only used for in-order delivery.
    early: Option<Arrival<B>>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum SlotStatus {
    Free,
    /// The frame is being received.
    Reserved,
    /// The message waits for delivery, or the consumer has it.
    Arrived,
    Processed,
}

/// The state of the direction in which this node receives.
pub(crate) struct ReceiveState<B> {
    rule: ReceiveRule,
    /// All messages up to this one are processed.
    processed_through: u64,
    /// The generation of the message `processed_through`.
    processed_generation: u64,
    /// The messages after `processed_through`.
    slots: VecDeque<Slot<B>>,
    /// The number of frames that are being received.
    arriving: u64,
    /// The number of frames that were received.
    received: u64,
    /// The highest sequence number of a frame that was received.
    highest: u64,
    /// The number of messages that arrived after a later one.
    out_of_order: u64,
    /// Messages to deliver, in the order of their arrival. Not used for
    /// in-order delivery.
    ready: VecDeque<Arrival<B>>,
    /// The next message for in-order delivery.
    next_in_order: u64,
    /// The delivered message that holds back the next one.
    unsettled: Option<u64>,
    /// Set when no more messages are delivered.
    ended: Option<TransportError>,
    /// The peer knows that a message was not processed.
    rejected: bool,
    /// The number of frames that the peer sent before it closed the direction.
    transmitted: Option<u64>,
    closed_gracefully: bool,
    waker: Option<Waker>,

    /// The last value that was reported to the peer.
    reported_through: u64,
    /// The peer wants an acknowledgement as soon as this message is processed.
    force_through: u64,
    /// The peer has no credits, so each processed message matters.
    credit_exhausted: bool,
    /// When the oldest unreported message was processed.
    pending_since: Option<Instant>,
}

impl<B> Inspect for ReceiveState<B> {
    fn inspect(&self, req: inspect::Request<'_>) {
        let count = |status| {
            self.slots
                .iter()
                .filter(|slot| slot.status == status)
                .count()
        };
        let waiting = self
            .slots
            .iter()
            .filter(|slot| slot.early.is_some())
            .count();
        req.respond()
            .field("window", self.rule.window)
            .field("in_order", self.rule.in_order)
            .field("highest_received", self.highest)
            .field("missing", self.gap())
            .field("processed_through", self.processed_through)
            .field("acknowledged_through", self.reported_through)
            .field("arriving", count(SlotStatus::Reserved))
            // Not delivered, or not acknowledged by the user.
            .field("unprocessed", count(SlotStatus::Arrived))
            .field("undelivered", self.ready.len() + waiting)
            .field("processed_early", count(SlotStatus::Processed))
            .field("generation", self.processed_generation)
            .field("expected_frames", self.transmitted)
            .field("ended", self.ended.as_ref().map(inspect::AsDisplay));
    }
}

impl<B> ReceiveState<B> {
    pub fn new(rule: ReceiveRule) -> Self {
        let slots = (0..rule.window).map(|_| Slot::new()).collect();
        Self {
            rule,
            processed_through: 0,
            processed_generation: 0,
            slots,
            arriving: 0,
            received: 0,
            highest: 0,
            out_of_order: 0,
            ready: VecDeque::new(),
            next_in_order: 1,
            unsettled: None,
            ended: None,
            rejected: false,
            transmitted: None,
            closed_gracefully: false,
            waker: None,
            reported_through: 0,
            force_through: 0,
            credit_exhausted: false,
            pending_since: None,
        }
    }

    fn slot(&mut self, sequence: u64) -> &mut Slot<B> {
        &mut self.slots[(sequence - self.processed_through - 1) as usize]
    }

    /// Reserves the place of a message before its payload is received. A second
    /// frame with the same sequence number is then an error, even if both
    /// arrive at the same time.
    pub fn reserve(&mut self, sequence: u64, generation: u64) -> Result<(), ChannelViolation> {
        if sequence <= self.processed_through {
            return Err(ChannelViolation::Duplicate(sequence));
        }
        let index = sequence - self.processed_through - 1;
        if index >= self.slots.len() as u64 {
            return Err(ChannelViolation::OutsideWindow(sequence));
        }
        let index = index as usize;
        if self.slots[index].status != SlotStatus::Free {
            return Err(ChannelViolation::Duplicate(sequence));
        }
        if self
            .transmitted
            .is_some_and(|count| self.received + self.arriving >= count)
        {
            return Err(ChannelViolation::InvalidState);
        }

        // Generations never decrease. Comparing with the nearest neighbors is
        // enough, because these were compared with theirs.
        let is_used = |slot: &&Slot<B>| slot.status != SlotStatus::Free;
        let before = self
            .slots
            .range(..index)
            .rev()
            .find(is_used)
            .map_or(self.processed_generation, |slot| slot.generation);
        let after = self
            .slots
            .range(index + 1..)
            .find(is_used)
            .map_or(u64::MAX, |slot| slot.generation);
        if !(before..=after).contains(&generation) {
            return Err(ChannelViolation::InvalidGeneration(sequence));
        }

        self.slots[index].status = SlotStatus::Reserved;
        self.slots[index].generation = generation;
        self.arriving += 1;
        Ok(())
    }

    pub fn out_of_order(&self) -> u64 {
        self.out_of_order
    }

    /// Returns the first message that was not received although a later one was.
    pub fn gap(&self) -> Option<u64> {
        if self.received == self.highest {
            return None;
        }
        let index = self
            .slots
            .iter()
            .position(|slot| matches!(slot.status, SlotStatus::Free | SlotStatus::Reserved))?;
        Some(self.processed_through + 1 + index as u64)
    }

    /// Returns whether the payload of new messages is discarded.
    pub fn is_ended(&self) -> bool {
        self.ended.is_some()
    }

    /// Records that the frame of a reserved message was received.
    pub fn frame_received(&mut self, sequence: u64, credit_exhausted: bool) {
        let slot = self.slot(sequence);
        assert_eq!(slot.status, SlotStatus::Reserved);
        slot.status = SlotStatus::Arrived;
        self.arriving -= 1;
        self.received += 1;
        self.out_of_order += u64::from(sequence < self.highest);
        self.highest = self.highest.max(sequence);
        self.credit_exhausted |= credit_exhausted;
    }

    /// Queues a received message for delivery. Returns it if messages are not
    /// delivered any more.
    pub fn deliver(&mut self, arrival: Arrival<B>, wakes: &mut WakeList) -> Option<Arrival<B>> {
        if self.is_ended() {
            return Some(arrival);
        }
        if arrival.force_ack {
            self.force_through = self.force_through.max(arrival.sequence);
        }
        if self.rule.in_order {
            let sequence = arrival.sequence;
            self.slot(sequence).early = Some(arrival);
        } else {
            self.ready.push_back(arrival);
        }
        wakes.extend(self.waker.take());
        None
    }

    fn next_arrival(&mut self) -> Option<Arrival<B>> {
        // Requests that arrive after the end are answered without a delivery, so
        // the watermark can pass the next message.
        if self.is_ended() {
            return None;
        }
        if !self.rule.in_order {
            return self.ready.pop_front();
        }
        if self.unsettled.is_some() {
            return None;
        }
        let index = (self.next_in_order - self.processed_through - 1) as usize;
        let arrival = self.slots.get_mut(index)?.early.take()?;
        self.unsettled = Some(self.next_in_order);
        self.next_in_order += 1;
        Some(arrival)
    }

    /// Waits for the next message. Returns `None` after the peer closed the
    /// direction gracefully.
    pub fn poll_receive(
        &mut self,
        waker: &Waker,
    ) -> Poll<Result<Option<Arrival<B>>, TransportError>> {
        if let Some(arrival) = self.next_arrival() {
            return Poll::Ready(Ok(Some(arrival)));
        }
        if let Some(error) = &self.ended {
            return Poll::Ready(Err(error.clone()));
        }
        if self.closed_gracefully {
            return Poll::Ready(Ok(None));
        }
        self.waker = Some(waker.clone());
        Poll::Pending
    }

    /// Records that a message was processed. Returns when to report it.
    pub fn processed(
        &mut self,
        sequence: u64,
        force_ack: bool,
        now: Instant,
        wakes: &mut WakeList,
    ) -> AckTime {
        let slot = self.slot(sequence);
        assert_eq!(slot.status, SlotStatus::Arrived);
        slot.status = SlotStatus::Processed;
        if force_ack {
            self.force_through = self.force_through.max(sequence);
        }
        while let Some(slot) = self
            .slots
            .pop_front_if(|slot| slot.status == SlotStatus::Processed)
        {
            self.processed_through += 1;
            self.processed_generation = slot.generation;
            self.slots.push_back(Slot::new());
        }
        if self.unsettled == Some(sequence) {
            self.unsettled = None;
            wakes.extend(self.waker.take());
        }

        let pending = self.processed_through - self.reported_through;
        if pending == 0 {
            return AckTime::Never;
        }
        let since = *self.pending_since.get_or_insert(now);
        // A forced acknowledgement waits until the watermark covers the
        // message.
        let is_forced =
            (self.reported_through + 1..=self.processed_through).contains(&self.force_through);
        if is_forced
            || self.credit_exhausted
            || pending >= self.rule.ack.max_pending
            || self.rule.ack.max_delay.is_zero()
        {
            AckTime::Now
        } else {
            AckTime::At(since.saturating_add(self.rule.ack.max_delay))
        }
    }

    /// Returns the value to report, if it was not reported yet.
    pub fn take_ack(&mut self) -> Option<u64> {
        if self.processed_through == self.reported_through {
            return None;
        }
        self.reported_through = self.processed_through;
        self.credit_exhausted = false;
        self.pending_since = None;
        Some(self.reported_through)
    }

    /// Stops the delivery with `error`. Returns the messages that were not
    /// delivered.
    pub fn end(&mut self, error: TransportError, wakes: &mut WakeList) -> Vec<Arrival<B>> {
        self.ended.get_or_insert(error);
        wakes.extend(self.waker.take());
        self.ready
            .drain(..)
            .chain(self.slots.iter_mut().filter_map(|slot| slot.early.take()))
            .collect()
    }

    /// Records that a message is reported as rejected. Returns whether this
    /// happened before. The first report ends the direction.
    pub fn mark_rejected(&mut self) -> bool {
        std::mem::replace(&mut self.rejected, true)
    }

    /// Records that the peer closed the direction after it sent `transmitted`
    /// messages.
    pub fn close(
        &mut self,
        mode: CloseMode,
        transmitted: u64,
        wakes: &mut WakeList,
    ) -> Result<(), ChannelViolation> {
        if self.transmitted.is_some() {
            return Err(ChannelViolation::InvalidState);
        }
        let is_valid = match mode {
            // The peer waited until all its messages were processed.
            CloseMode::Graceful => {
                transmitted == self.processed_through && transmitted == self.received
            }
            CloseMode::Reset => {
                transmitted >= self.received + self.arriving
                    && transmitted <= self.processed_through + self.slots.len() as u64
            }
        };
        if !is_valid {
            return Err(ChannelViolation::InvalidCount(transmitted));
        }
        self.transmitted = Some(transmitted);
        self.closed_gracefully = mode == CloseMode::Graceful;
        wakes.extend(self.waker.take());
        Ok(())
    }

    /// Returns the number of messages that the peer sent, if it closed the
    /// direction.
    pub fn transmitted(&self) -> Option<u64> {
        self.transmitted
    }

    /// Returns whether the peer closed the direction.
    pub fn is_closed(&self) -> bool {
        self.transmitted.is_some()
    }

    /// Returns whether the peer closed the direction and all its frames
    /// arrived.
    pub fn is_drained(&self) -> bool {
        self.transmitted == Some(self.received)
    }
}

impl<B> Slot<B> {
    fn new() -> Self {
        Self {
            status: SlotStatus::Free,
            generation: 0,
            early: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    const DELAY: Duration = Duration::from_millis(1);

    struct Channel(ReceiveState<()>);

    impl Channel {
        fn new(window: u32, in_order: bool, max_pending: u64) -> Self {
            Self(ReceiveState::new(ReceiveRule {
                window,
                in_order,
                ack: AckRule {
                    max_pending,
                    max_delay: DELAY,
                },
            }))
        }

        fn arrive(&mut self, sequence: u64) -> Result<(), ChannelViolation> {
            self.arrive_with(sequence, 0, false, false)
        }

        fn arrive_with(
            &mut self,
            sequence: u64,
            generation: u64,
            force_ack: bool,
            credit_exhausted: bool,
        ) -> Result<(), ChannelViolation> {
            self.0.reserve(sequence, generation)?;
            self.0.frame_received(sequence, credit_exhausted);
            let arrival = Arrival {
                sequence,
                generation,
                is_request: false,
                force_ack,
                credit_exhausted,
                len: 0,
                buffer: (),
            };
            self.0.deliver(arrival, &mut WakeList::new());
            Ok(())
        }

        /// Returns the sequence number of the next message.
        fn receive(&mut self) -> Option<u64> {
            match self.0.poll_receive(Waker::noop()) {
                Poll::Ready(result) => result.unwrap().map(|arrival| arrival.sequence),
                Poll::Pending => None,
            }
        }

        fn process(&mut self, sequence: u64, force: bool, now: u64) -> AckTime {
            let now = Instant::from_nanos(now);
            self.0.processed(sequence, force, now, &mut WakeList::new())
        }
    }

    #[test]
    fn unordered_messages_are_delivered_as_they_arrive() {
        let mut channel = Channel::new(4, false, 1);
        for sequence in [3, 1, 2] {
            channel.arrive(sequence).unwrap();
        }
        let received: Vec<_> = std::iter::from_fn(|| channel.receive()).collect();
        assert_eq!(received, [3, 1, 2]);
    }

    #[test]
    fn in_order_messages_wait_for_the_previous_one_to_be_processed() {
        let mut channel = Channel::new(4, true, 1);
        channel.arrive(2).unwrap();
        assert_eq!(channel.receive(), None);
        channel.arrive(1).unwrap();
        assert_eq!(channel.receive(), Some(1));
        assert_eq!(channel.receive(), None);
        channel.process(1, false, 0);
        assert_eq!(channel.receive(), Some(2));
    }

    #[test]
    fn duplicates_and_messages_outside_the_window_are_errors() {
        let mut channel = Channel::new(3, false, 1);
        assert_eq!(channel.arrive(4), Err(ChannelViolation::OutsideWindow(4)));
        assert_eq!(
            channel.arrive(u64::MAX),
            Err(ChannelViolation::OutsideWindow(u64::MAX))
        );
        // While the payload of the first copy is still being received.
        channel.0.reserve(2, 0).unwrap();
        assert_eq!(channel.arrive(2), Err(ChannelViolation::Duplicate(2)));
        channel.arrive(1).unwrap();
        assert_eq!(channel.arrive(1), Err(ChannelViolation::Duplicate(1)));
        channel.process(1, false, 0);
        assert_eq!(channel.arrive(1), Err(ChannelViolation::Duplicate(1)));
        // The window moved.
        channel.arrive(4).unwrap();
    }

    #[test]
    fn generations_do_not_decrease() {
        let mut channel = Channel::new(8, false, 1);
        let error = |sequence| Err(ChannelViolation::InvalidGeneration(sequence));
        channel.arrive_with(3, 5, false, false).unwrap();
        assert_eq!(channel.arrive_with(5, 4, false, false), error(5));
        assert_eq!(channel.arrive_with(1, 6, false, false), error(1));
        channel.arrive_with(5, u64::MAX, false, false).unwrap();
        channel.arrive_with(1, 2, false, false).unwrap();
        assert_eq!(channel.arrive_with(2, 1, false, false), error(2));
        channel.arrive_with(2, 5, false, false).unwrap();
        for sequence in 1..=3 {
            channel.process(sequence, false, 0);
        }
        // The last processed message counts, too.
        assert_eq!(channel.arrive_with(4, 4, false, false), error(4));
    }

    #[test]
    fn acknowledgements_follow_the_rule() {
        let delay = DELAY.as_nanos() as u64;
        let mut channel = Channel::new(8, false, 3);
        for sequence in 1..=8 {
            channel.arrive(sequence).unwrap();
        }
        // Processing out of order does not move the watermark.
        assert_eq!(channel.process(2, false, 10), AckTime::Never);
        assert_eq!(channel.0.take_ack(), None);
        // The delay starts with the oldest unreported message.
        let at = AckTime::At(Instant::from_nanos(20 + delay));
        assert_eq!(channel.process(1, false, 20), at);
        assert_eq!(channel.process(4, false, 30), at);
        assert_eq!(channel.process(3, false, 40), AckTime::Now);
        assert_eq!(channel.0.take_ack(), Some(4));
        assert_eq!(channel.0.take_ack(), None);

        // A forced acknowledgement waits for the watermark.
        assert_eq!(channel.process(6, true, 50), AckTime::Never);
        assert_eq!(channel.process(5, false, 60), AckTime::Now);
        assert_eq!(channel.0.take_ack(), Some(6));
        assert!(matches!(channel.process(7, false, 70), AckTime::At(_)));
    }

    #[test]
    fn exhausted_credits_cause_acknowledgements_until_one_is_sent() {
        let mut channel = Channel::new(4, false, 100);
        channel.arrive_with(4, 0, false, true).unwrap();
        for sequence in 1..=3 {
            channel.arrive(sequence).unwrap();
        }
        assert_eq!(channel.process(1, false, 0), AckTime::Now);
        assert_eq!(channel.process(2, false, 0), AckTime::Now);
        channel.0.take_ack();
        assert!(matches!(channel.process(3, false, 0), AckTime::At(_)));
        channel.0.take_ack();
        channel.arrive_with(5, 0, true, false).unwrap();
        channel.process(4, false, 0);
        assert_eq!(channel.process(5, false, 0), AckTime::Now);
    }

    #[test]
    fn end_returns_undelivered_messages() {
        for in_order in [false, true] {
            let mut channel = Channel::new(4, in_order, 1);
            for sequence in [1, 3] {
                channel.arrive(sequence).unwrap();
            }
            assert_eq!(channel.receive(), Some(1));
            let mut wakes = WakeList::new();
            let rest = channel.0.end(TransportError::ChannelReset, &mut wakes);
            assert_eq!(rest.iter().map(|a| a.sequence).collect::<Vec<_>>(), [3]);
            assert!(matches!(
                channel.0.poll_receive(Waker::noop()),
                Poll::Ready(Err(TransportError::ChannelReset))
            ));
            // The consumer can still finish the message that it has.
            channel.process(1, false, 0);
            // A request that arrives later is answered without a delivery.
            channel.arrive(2).unwrap();
            channel.process(2, false, 0);
            channel.process(3, false, 0);
            assert!(channel.0.poll_receive(Waker::noop()).is_ready());
        }
    }

    #[test]
    fn close_checks_the_number_of_messages() {
        let close =
            |channel: &mut Channel, mode, count| channel.0.close(mode, count, &mut WakeList::new());
        let invalid = |count| Err(ChannelViolation::InvalidCount(count));
        let mut channel = Channel::new(4, false, 1);
        channel.arrive(1).unwrap();
        channel.arrive(3).unwrap();
        // Not all messages are processed.
        assert_eq!(close(&mut channel, CloseMode::Graceful, 2), invalid(2));
        assert_eq!(close(&mut channel, CloseMode::Reset, 1), invalid(1));
        assert_eq!(close(&mut channel, CloseMode::Reset, 5), invalid(5));
        close(&mut channel, CloseMode::Reset, 3).unwrap();
        assert!(channel.0.is_closed() && !channel.0.is_drained());
        assert_eq!(
            close(&mut channel, CloseMode::Reset, 3),
            Err(ChannelViolation::InvalidState)
        );
        channel.arrive(4).unwrap();
        assert!(channel.0.is_drained());
        assert_eq!(channel.arrive(2), Err(ChannelViolation::InvalidState));

        let mut channel = Channel::new(4, false, 1);
        channel.arrive(1).unwrap();
        channel.receive();
        channel.process(1, false, 0);
        close(&mut channel, CloseMode::Graceful, 1).unwrap();
        assert!(channel.0.is_drained());
        assert_eq!(channel.receive(), None);
        assert!(channel.0.poll_receive(Waker::noop()).is_ready());
    }
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The sending side of a channel.

use crate::ChannelViolation;
use crate::TransportError;
use crate::wake::WakeList;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::task::Poll;
use std::task::Waker;

/// A point in the sequence of operations of a channel.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) struct Cutoff {
    /// The last message before the point.
    sequence: u64,
}

/// The end of a request.
pub(crate) enum Outcome<B> {
    /// The peer sent a response of `len` bytes.
    Response { buffer: B, len: usize },
    /// The peer sent only a status.
    Status(u32),
    /// The request did not get an answer.
    Failed(TransportError),
}

/// A message that has its sequence number.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) struct Commit {
    pub sequence: u64,
    /// Whether this message used the last credit.
    pub credit_exhausted: bool,
}

struct InFlight {
    on_wire: bool,
    /// The waker of the ticket.
    waker: Option<Waker>,
}

struct Request<B> {
    /// The buffer for the response, until a terminal frame arrives.
    buffer: Option<B>,
    /// The waker of the caller, or `None` if it does not wait any more.
    waker: Option<Waker>,
    abandoned: bool,
}

struct Waiter {
    id: u64,
    waker: Waker,
}

/// The state of the direction in which this node sends. `B` is the type of the
/// response buffers.
pub(crate) struct SendState<B> {
    /// The number of receive buffers of the peer.
    window: u64,
    /// The sequence number of the last message that was sent.
    committed: u64,
    /// All messages up to this one have started to be sent.
    on_wire_through: u64,
    /// All messages up to this one are processed by the peer.
    processed_through: u64,
    /// Messages after `processed_through`, up to `committed`.
    in_flight: VecDeque<InFlight>,
    /// Credits of messages that have no sequence number yet.
    reserved: u64,
    /// Sends that wait for a credit, in FIFO order.
    waiters: VecDeque<Waiter>,
    cutoff_waiters: Vec<(Cutoff, Waiter)>,
    next_waiter: u64,
    /// Requests without a terminal frame.
    requests: BTreeMap<u64, Request<B>>,
    /// Ends of requests that the callers did not take yet.
    outcomes: HashMap<u64, Outcome<B>>,
    /// Set when no more messages are accepted.
    closed: Option<TransportError>,
    /// Set when messages can be lost.
    failure: Option<TransportError>,
}

impl<B> SendState<B> {
    pub fn new(window: u32) -> Self {
        Self {
            window: window.into(),
            committed: 0,
            on_wire_through: 0,
            processed_through: 0,
            in_flight: VecDeque::new(),
            reserved: 0,
            waiters: VecDeque::new(),
            cutoff_waiters: Vec::new(),
            next_waiter: 0,
            requests: BTreeMap::new(),
            outcomes: HashMap::new(),
            closed: None,
            failure: None,
        }
    }

    /// Sets the window when the peer reports it. No message was sent before.
    pub fn set_window(&mut self, window: u32) {
        assert_eq!(self.committed, 0);
        self.window = window.into();
    }

    /// Returns the sequence number of the last message.
    pub fn committed(&self) -> u64 {
        self.committed
    }

    /// Returns the error for new operations, if there is one.
    pub fn closed(&self) -> Option<&TransportError> {
        self.closed.as_ref()
    }

    pub fn has_requests(&self) -> bool {
        !self.requests.is_empty()
    }

    fn credits(&self) -> u64 {
        self.window - (self.committed - self.processed_through) - self.reserved
    }

    fn new_waiter(&mut self, waker: &Waker) -> Waiter {
        self.next_waiter += 1;
        Waiter {
            id: self.next_waiter,
            waker: waker.clone(),
        }
    }

    /// Wakes the first waiting send if it can continue.
    fn wake_next(&self, wakes: &mut WakeList) {
        if self.credits() != 0
            && let Some(waiter) = self.waiters.front()
        {
            wakes.push(waiter.waker.clone());
        }
    }

    /// Reserves a credit. `waiter` is the state of the caller between calls.
    ///
    /// The caller must then call [`Self::commit`] or [`Self::release`], or
    /// [`Self::cancel_wait`] if it does not wait until this returns.
    pub fn poll_reserve(
        &mut self,
        waiter: &mut Option<u64>,
        waker: &Waker,
        wakes: &mut WakeList,
    ) -> Poll<Result<(), TransportError>> {
        if let Some(error) = &self.closed {
            *waiter = None;
            return Poll::Ready(Err(error.clone()));
        }
        let position = waiter.and_then(|id| self.waiters.iter().position(|w| w.id == id));
        let is_next = match position {
            Some(position) => position == 0,
            None => self.waiters.is_empty(),
        };
        if is_next && self.credits() != 0 {
            if position.is_some() {
                self.waiters.pop_front();
            }
            *waiter = None;
            self.reserved += 1;
            self.wake_next(wakes);
            return Poll::Ready(Ok(()));
        }
        match position {
            Some(position) => self.waiters[position].waker.clone_from(waker),
            None => {
                let new = self.new_waiter(waker);
                *waiter = Some(new.id);
                self.waiters.push_back(new);
            }
        }
        Poll::Pending
    }

    /// Ends a wait for a credit.
    pub fn cancel_wait(&mut self, id: u64, wakes: &mut WakeList) {
        self.waiters.retain(|waiter| waiter.id != id);
        self.wake_next(wakes);
    }

    /// Returns a reserved credit.
    pub fn release(&mut self, wakes: &mut WakeList) {
        self.reserved -= 1;
        self.wake_next(wakes);
    }

    /// Uses a reserved credit to send a message. `request` contains the buffer
    /// for the response if the message is a request.
    pub fn commit(&mut self, request: Option<B>) -> Result<Commit, TransportError> {
        self.reserved -= 1;
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }
        self.committed += 1;
        self.in_flight.push_back(InFlight {
            on_wire: false,
            waker: None,
        });
        if let Some(buffer) = request {
            self.requests.insert(
                self.committed,
                Request {
                    buffer: Some(buffer),
                    waker: None,
                    abandoned: false,
                },
            );
        }
        Ok(Commit {
            sequence: self.committed,
            credit_exhausted: self.credits() == 0,
        })
    }

    /// Records that the backend starts to send a message.
    pub fn on_wire(&mut self, sequence: u64) {
        let base = self.processed_through + 1;
        // An acknowledgement cannot cover a message that is not on the wire.
        self.in_flight[(sequence - base) as usize].on_wire = true;
        while self
            .in_flight
            .get((self.on_wire_through + 1 - base) as usize)
            .is_some_and(|message| message.on_wire)
        {
            self.on_wire_through += 1;
        }
    }

    /// Processes an acknowledgement of the peer.
    pub fn on_ack(
        &mut self,
        processed_through: u64,
        wakes: &mut WakeList,
    ) -> Result<(), ChannelViolation> {
        if !(self.processed_through..=self.on_wire_through).contains(&processed_through) {
            return Err(ChannelViolation::InvalidAck(processed_through));
        }
        let count = (processed_through - self.processed_through) as usize;
        let tickets = self.in_flight.drain(..count).filter_map(|m| m.waker);
        wakes.extend(tickets);
        self.processed_through = processed_through;
        self.wake_next(wakes);
        self.wake_reached(wakes);
        Ok(())
    }

    /// Processes the rejection of a data message by the peer.
    pub fn on_error(
        &mut self,
        sequence: u64,
        code: u32,
        wakes: &mut WakeList,
    ) -> Result<(), ChannelViolation> {
        if sequence <= self.processed_through || sequence > self.on_wire_through {
            return Err(ChannelViolation::InvalidAck(sequence));
        }
        self.fail(TransportError::PeerRejected { code, sequence }, wakes);
        Ok(())
    }

    /// Checks whether the peer processed a message. Registers `waker` if not.
    pub fn poll_processed(
        &mut self,
        sequence: u64,
        waker: &Waker,
    ) -> Poll<Result<(), TransportError>> {
        if sequence <= self.processed_through {
            return Poll::Ready(Ok(()));
        }
        if let Some(error) = &self.failure {
            return Poll::Ready(Err(error.clone()));
        }
        let index = (sequence - self.processed_through - 1) as usize;
        self.in_flight[index].waker = Some(waker.clone());
        Poll::Pending
    }

    /// Returns the current end of the sequence of operations.
    pub fn cutoff(&self) -> Cutoff {
        Cutoff {
            sequence: self.committed,
        }
    }

    fn is_reached(&self, cutoff: Cutoff) -> bool {
        self.processed_through >= cutoff.sequence
            && self
                .requests
                .first_key_value()
                .is_none_or(|(&sequence, _)| sequence > cutoff.sequence)
    }

    fn wake_reached(&mut self, wakes: &mut WakeList) {
        for (cutoff, waiter) in &self.cutoff_waiters {
            if self.is_reached(*cutoff) {
                wakes.push(waiter.waker.clone());
            }
        }
    }

    /// Waits until all operations before `cutoff` are complete.
    pub fn poll_reached(
        &mut self,
        cutoff: Cutoff,
        waiter: &mut Option<u64>,
        waker: &Waker,
    ) -> Poll<Result<(), TransportError>> {
        let result = if self.is_reached(cutoff) {
            Ok(())
        } else if let Some(error) = &self.failure {
            Err(error.clone())
        } else {
            let position = self
                .cutoff_waiters
                .iter()
                .position(|(_, w)| Some(w.id) == *waiter);
            match position {
                Some(position) => self.cutoff_waiters[position].1.waker.clone_from(waker),
                None => {
                    let new = self.new_waiter(waker);
                    *waiter = Some(new.id);
                    self.cutoff_waiters.push((cutoff, new));
                }
            }
            return Poll::Pending;
        };
        if let Some(id) = waiter.take() {
            self.cancel_reached(id);
        }
        Poll::Ready(result)
    }

    /// Ends a wait for a cutoff.
    pub fn cancel_reached(&mut self, id: u64) {
        self.cutoff_waiters.retain(|(_, waiter)| waiter.id != id);
    }

    /// Takes the buffer for the terminal frame of a request.
    pub fn begin_terminal(&mut self, sequence: u64) -> Result<B, ChannelViolation> {
        // The peer cannot answer a request that was not sent.
        let is_sent = sequence <= self.on_wire_through
            || self
                .in_flight
                .get((sequence - self.processed_through - 1) as usize)
                .is_some_and(|message| message.on_wire);
        self.requests
            .get_mut(&sequence)
            .filter(|_| is_sent)
            .and_then(|request| request.buffer.take())
            .ok_or(ChannelViolation::UnknownRequest(sequence))
    }

    /// Ends a request.
    pub fn end_request(&mut self, sequence: u64, outcome: Outcome<B>, wakes: &mut WakeList) {
        let Some(request) = self.requests.remove(&sequence) else {
            return;
        };
        if !request.abandoned {
            self.outcomes.insert(sequence, outcome);
            wakes.extend(request.waker);
        }
        self.wake_reached(wakes);
    }

    /// Waits for the end of a request.
    pub fn poll_outcome(&mut self, sequence: u64, waker: &Waker) -> Poll<Outcome<B>> {
        if let Some(outcome) = self.outcomes.remove(&sequence) {
            return Poll::Ready(outcome);
        }
        if let Some(request) = self.requests.get_mut(&sequence) {
            request.waker = Some(waker.clone());
        }
        Poll::Pending
    }

    /// Records that the caller does not wait for the end of a request. The
    /// response is discarded when it arrives.
    pub fn abandon_request(&mut self, sequence: u64) {
        self.outcomes.remove(&sequence);
        if let Some(request) = self.requests.get_mut(&sequence) {
            request.abandoned = true;
        }
    }

    /// Stops accepting messages. The messages in flight are still processed.
    pub fn close(&mut self, error: TransportError, wakes: &mut WakeList) {
        self.closed.get_or_insert(error);
        wakes.extend(self.waiters.drain(..).map(|waiter| waiter.waker));
    }

    /// Fails all operations except for requests that the peer still answers.
    pub fn fail(&mut self, error: TransportError, wakes: &mut WakeList) {
        self.closed = Some(error.clone());
        self.failure.get_or_insert(error);
        wakes.extend(self.waiters.drain(..).map(|waiter| waiter.waker));
        wakes.extend(self.in_flight.iter_mut().filter_map(|m| m.waker.take()));
        wakes.extend(self.cutoff_waiters.iter().map(|(_, w)| w.waker.clone()));
    }

    /// Ends all requests with an error.
    pub fn fail_requests(&mut self, error: &TransportError, wakes: &mut WakeList) {
        while let Some((&sequence, _)) = self.requests.first_key_value() {
            self.end_request(sequence, Outcome::Failed(error.clone()), wakes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    fn noop() -> &'static Waker {
        Waker::noop()
    }

    fn try_send(state: &mut SendState<()>) -> Option<Commit> {
        let mut waiter = None;
        let mut wakes = WakeList::new();
        match state.poll_reserve(&mut waiter, noop(), &mut wakes) {
            Poll::Ready(result) => {
                result.unwrap();
                Some(state.commit(None).unwrap())
            }
            Poll::Pending => {
                state.cancel_wait(waiter.unwrap(), &mut wakes);
                None
            }
        }
    }

    fn ack(state: &mut SendState<()>, through: u64) -> Result<(), ChannelViolation> {
        state.on_ack(through, &mut WakeList::new())
    }

    #[test]
    fn window_limits_messages_in_flight() {
        let mut state = SendState::new(3);
        let commits: Vec<_> = std::iter::from_fn(|| try_send(&mut state)).collect();
        assert_eq!(
            commits
                .iter()
                .map(|c| (c.sequence, c.credit_exhausted))
                .collect::<Vec<_>>(),
            [(1, false), (2, false), (3, true)]
        );
        for sequence in 1..=3 {
            state.on_wire(sequence);
        }
        ack(&mut state, 2).unwrap();
        assert_eq!(try_send(&mut state).unwrap().sequence, 4);
        assert!(try_send(&mut state).unwrap().credit_exhausted);
        assert!(try_send(&mut state).is_none());
    }

    #[test]
    fn a_reserved_credit_counts_until_it_is_released() {
        let mut state = SendState::<()>::new(1);
        let mut wakes = WakeList::new();
        assert!(state.poll_reserve(&mut None, noop(), &mut wakes).is_ready());
        assert!(try_send(&mut state).is_none());
        state.release(&mut wakes);
        // No sequence number was used.
        assert_eq!(try_send(&mut state).unwrap().sequence, 1);
    }

    #[test]
    fn waiting_sends_are_served_in_order() {
        let mut state = SendState::<()>::new(1);
        let mut wakes = WakeList::new();
        try_send(&mut state).unwrap();
        state.on_wire(1);
        let (mut a, mut b) = (None, None);
        assert!(state.poll_reserve(&mut a, noop(), &mut wakes).is_pending());
        assert!(state.poll_reserve(&mut b, noop(), &mut wakes).is_pending());
        ack(&mut state, 1).unwrap();
        // Neither the second one nor a new one overtakes the first one.
        assert!(state.poll_reserve(&mut b, noop(), &mut wakes).is_pending());
        assert!(try_send(&mut state).is_none());
        // If the first one gives up, the second one is next.
        state.cancel_wait(a.unwrap(), &mut wakes);
        assert!(state.poll_reserve(&mut b, noop(), &mut wakes).is_ready());
    }

    #[test]
    fn acknowledgement_must_match_what_was_sent() {
        let mut state = SendState::new(4);
        for _ in 0..4 {
            try_send(&mut state).unwrap();
        }
        assert_eq!(ack(&mut state, 1), Err(ChannelViolation::InvalidAck(1)));
        // Messages start on different connections, so only the prefix counts.
        state.on_wire(1);
        state.on_wire(3);
        assert_eq!(ack(&mut state, 2), Err(ChannelViolation::InvalidAck(2)));
        assert_eq!(ack(&mut state, 3), Err(ChannelViolation::InvalidAck(3)));
        state.on_wire(2);
        ack(&mut state, 3).unwrap();
        ack(&mut state, 3).unwrap();
        assert_eq!(ack(&mut state, 2), Err(ChannelViolation::InvalidAck(2)));
        state.on_wire(4);
        ack(&mut state, 4).unwrap();
    }

    #[test]
    fn cutoff_covers_messages_and_requests_before_it() {
        let mut state = SendState::new(4);
        let mut wakes = WakeList::new();
        let reached = |state: &mut SendState<()>, cutoff| {
            let mut waiter = None;
            let result = state.poll_reached(cutoff, &mut waiter, noop());
            if let Some(id) = waiter {
                state.cancel_reached(id);
            }
            result.is_ready()
        };
        assert!(state.poll_reserve(&mut None, noop(), &mut wakes).is_ready());
        let request = state.commit(Some(())).unwrap().sequence;
        let cutoff = state.cutoff();
        try_send(&mut state).unwrap();
        state.on_wire(1);
        state.on_wire(2);
        assert!(!reached(&mut state, cutoff));
        // The acknowledgement does not complete the request.
        ack(&mut state, 1).unwrap();
        assert!(!reached(&mut state, cutoff));
        state.begin_terminal(request).unwrap();
        assert_eq!(
            state.begin_terminal(request),
            Err(ChannelViolation::UnknownRequest(request))
        );
        state.end_request(request, Outcome::Status(0), &mut wakes);
        assert!(reached(&mut state, cutoff));
        let end = state.cutoff();
        assert!(!reached(&mut state, end));
        assert!(matches!(
            state.poll_outcome(request, noop()),
            Poll::Ready(Outcome::Status(0))
        ));
    }

    #[test]
    fn terminal_frame_needs_a_sent_request() {
        let mut state = SendState::new(4);
        let mut wakes = WakeList::new();
        assert!(state.poll_reserve(&mut None, noop(), &mut wakes).is_ready());
        try_send(&mut state).unwrap();
        state.commit(Some(())).unwrap();
        // Message 1 is no request, and message 2 is not on the wire.
        state.on_wire(1);
        for sequence in [0, 1, 2, 3] {
            assert_eq!(
                state.begin_terminal(sequence),
                Err(ChannelViolation::UnknownRequest(sequence))
            );
        }
        state.on_wire(2);
        state.begin_terminal(2).unwrap();
    }

    #[test]
    fn close_keeps_messages_in_flight_and_fail_does_not() {
        let mut state = SendState::new(4);
        let mut wakes = WakeList::new();
        try_send(&mut state).unwrap();
        try_send(&mut state).unwrap();
        assert!(state.poll_reserve(&mut None, noop(), &mut wakes).is_ready());
        state.close(TransportError::ChannelClosed, &mut wakes);
        // A send that waited for something else after its credit fails.
        assert!(matches!(
            state.commit(None),
            Err(TransportError::ChannelClosed)
        ));
        assert!(state.poll_processed(1, noop()).is_pending());
        state.on_wire(1);
        state.on_wire(2);
        ack(&mut state, 1).unwrap();
        state.on_error(2, 7, &mut wakes).unwrap();
        assert!(matches!(
            state.poll_processed(1, noop()),
            Poll::Ready(Ok(()))
        ));
        assert!(matches!(
            state.poll_processed(2, noop()),
            Poll::Ready(Err(TransportError::PeerRejected {
                code: 7,
                sequence: 2
            }))
        ));
    }
}

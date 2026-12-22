// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The sending side of a channel.

use crate::ChannelId;
use crate::ChannelViolation;
use crate::TransportError;
use crate::wake::WakeList;
use crate::wake::register;
use inspect::Inspect;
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
    /// The last placement of guest memory before the point.
    placement: u64,
}

/// What an operation waits for.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) enum Target {
    /// All messages and requests before the point are complete.
    Cutoff(Cutoff),
    /// The generation is ended, and all its messages and requests are complete.
    Generation(u64),
}

/// A request to end the generations of a channel.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct GenerationRequest {
    /// The channel can end all generations up to and including this one.
    pub end_through: u64,
    /// The channel that waits for it.
    pub requested_by: ChannelId,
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
    pub generation: u64,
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
    /// A placement without a message only waits for its generation.
    needs_credit: bool,
    /// The barrier that the operation waited for is withdrawn.
    cancelled: bool,
}

/// Generations that ended together.
struct EndedGenerations {
    /// The last one.
    through: u64,
    cutoff: Cutoff,
}

/// A generation that waits for the dependencies of the channel.
struct Barrier {
    generation: u64,
    waker: Option<Waker>,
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
    target_waiters: Vec<(Target, Waiter)>,
    next_waiter: u64,
    /// The generation of the next message.
    generation: u64,
    /// The last generation that accepts no more messages.
    ended: Option<u64>,
    /// Ended generations that are not complete, in order.
    incomplete: VecDeque<EndedGenerations>,
    /// The next generation, if its start is pending.
    barrier: Option<Barrier>,
    /// The highest request to end generations.
    generation_request: Option<GenerationRequest>,
    request_waiters: Vec<Waker>,
    /// Requests without a terminal frame.
    requests: BTreeMap<u64, Request<B>>,
    /// Ends of requests that the callers did not take yet.
    outcomes: HashMap<u64, Outcome<B>>,
    /// The number of placements of guest memory that started. It is also the
    /// number of the last one.
    started_placements: u64,
    /// The placements that the backend has not reported, with the wakers of
    /// their tickets.
    placements: BTreeMap<u64, Option<Waker>>,
    /// The placements that belong to a message, by its sequence number.
    message_placements: HashMap<u64, u64>,
    /// Set when no more messages are accepted.
    closed: Option<TransportError>,
    /// Set when messages can be lost.
    failure: Option<TransportError>,
}

impl<B> Inspect for SendState<B> {
    fn inspect(&self, req: inspect::Request<'_>) {
        req.respond()
            .field("window", self.window)
            .field("sent_through", self.committed)
            .field("on_wire_through", self.on_wire_through)
            .field("processed_through", self.processed_through)
            .field("reserved_credits", self.reserved)
            .field("waiting_sends", self.waiters.len())
            .field("waiting_operations", self.target_waiters.len())
            .field("open_requests", self.requests.len())
            .field("open_placements", self.placements.len())
            .field("generation", self.generation)
            .field("is_generation_open", self.is_generation_open())
            // A closed channel has ended all generations.
            .field(
                "ended_generation",
                self.ended.filter(|&ended| ended != u64::MAX),
            )
            .field(
                "requested_generation_end",
                self.generation_request.map(|request| request.end_through),
            )
            .field("closed", self.closed.as_ref().map(inspect::AsDisplay))
            .field("failure", self.failure.as_ref().map(inspect::AsDisplay));
    }
}

/// How far a generation is.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Inspect)]
#[inspect(tag = "state")]
pub(crate) enum GenerationProgress {
    /// The user has not ended it.
    NotEnded,
    /// It is ended, but the peer has not processed all its messages.
    InFlight {
        messages: u64,
        requests: usize,
        placements: usize,
    },
    Complete,
    Failed,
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
            target_waiters: Vec::new(),
            next_waiter: 0,
            generation: 0,
            ended: None,
            incomplete: VecDeque::new(),
            barrier: None,
            generation_request: None,
            request_waiters: Vec::new(),
            requests: BTreeMap::new(),
            outcomes: HashMap::new(),
            started_placements: 0,
            placements: BTreeMap::new(),
            message_placements: HashMap::new(),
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

    /// Returns the error that failed the direction.
    pub fn failure(&self) -> Option<&TransportError> {
        self.failure.as_ref()
    }

    /// Returns the number of messages that the peer has not processed.
    pub fn outstanding(&self) -> u64 {
        self.committed - self.processed_through
    }

    pub fn window(&self) -> u64 {
        self.window
    }

    /// Returns the number of requests without a terminal frame.
    pub fn requests(&self) -> usize {
        self.requests.len()
    }

    pub fn has_requests(&self) -> bool {
        !self.requests.is_empty()
    }

    fn credits(&self) -> u64 {
        self.window - (self.committed - self.processed_through) - self.reserved
    }

    fn new_waiter(&mut self, waker: &Waker, needs_credit: bool) -> Waiter {
        self.next_waiter += 1;
        Waiter {
            id: self.next_waiter,
            waker: waker.clone(),
            needs_credit,
            cancelled: false,
        }
    }

    /// Returns whether the current generation accepts messages.
    pub fn is_generation_open(&self) -> bool {
        self.ended < Some(self.generation)
    }

    /// Wakes the first waiting send if it can continue.
    fn wake_next(&self, wakes: &mut WakeList) {
        if self.is_generation_open()
            && let Some(waiter) = self.waiters.front()
            && (self.credits() != 0 || !waiter.needs_credit)
        {
            wakes.push(waiter.waker.clone());
        }
    }

    /// Reserves a credit while the current generation accepts messages.
    /// `waiter` is the state of the caller between calls.
    ///
    /// The caller must then call [`Self::commit`] or [`Self::release`], or
    /// [`Self::cancel_wait`] if it does not wait until this returns.
    pub fn poll_reserve(
        &mut self,
        waiter: &mut Option<u64>,
        waker: &Waker,
        wakes: &mut WakeList,
    ) -> Poll<Result<(), TransportError>> {
        std::task::ready!(self.poll_turn(waiter, true, waker, wakes))?;
        self.reserved += 1;
        self.wake_next(wakes);
        Poll::Ready(Ok(()))
    }

    /// Like [`Self::poll_reserve`], for a placement of guest memory without a
    /// message. It needs no credit.
    ///
    /// The caller must then call [`Self::commit_placement`].
    pub fn poll_place(
        &mut self,
        waiter: &mut Option<u64>,
        waker: &Waker,
        wakes: &mut WakeList,
    ) -> Poll<Result<(), TransportError>> {
        std::task::ready!(self.poll_turn(waiter, false, waker, wakes))?;
        self.wake_next(wakes);
        Poll::Ready(Ok(()))
    }

    fn poll_turn(
        &mut self,
        waiter: &mut Option<u64>,
        needs_credit: bool,
        waker: &Waker,
        wakes: &mut WakeList,
    ) -> Poll<Result<(), TransportError>> {
        if let Some(error) = &self.closed {
            *waiter = None;
            return Poll::Ready(Err(error.clone()));
        }
        let position = waiter.and_then(|id| self.waiters.iter().position(|w| w.id == id));
        if let Some(position) = position
            && self.waiters[position].cancelled
        {
            self.waiters.remove(position);
            *waiter = None;
            self.wake_next(wakes);
            return Poll::Ready(Err(TransportError::Cancelled));
        }
        let is_next = match position {
            Some(position) => position == 0,
            None => self.waiters.is_empty(),
        };
        if is_next && (self.credits() != 0 || !needs_credit) && self.is_generation_open() {
            if position.is_some() {
                self.waiters.pop_front();
            }
            *waiter = None;
            return Poll::Ready(Ok(()));
        }
        match position {
            Some(position) => self.waiters[position].waker.clone_from(waker),
            None => {
                let new = self.new_waiter(waker, needs_credit);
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
    ///
    /// Returns `None` if the generation ended since the credit was reserved.
    /// The credit is then released, and the message must wait again, because it
    /// belongs to a later generation.
    pub fn commit(
        &mut self,
        request: &mut Option<B>,
        wakes: &mut WakeList,
    ) -> Result<Option<Commit>, TransportError> {
        if let Some(error) = &self.closed {
            let error = error.clone();
            self.release(wakes);
            return Err(error);
        }
        if !self.is_generation_open() {
            self.release(wakes);
            return Ok(None);
        }
        self.reserved -= 1;
        self.committed += 1;
        self.in_flight.push_back(InFlight {
            on_wire: false,
            waker: None,
        });
        if let Some(buffer) = request.take() {
            self.requests.insert(
                self.committed,
                Request {
                    buffer: Some(buffer),
                    waker: None,
                    abandoned: false,
                },
            );
        }
        Ok(Some(Commit {
            sequence: self.committed,
            generation: self.generation,
            credit_exhausted: self.credits() == 0,
        }))
    }

    /// Assigns the generation to a placement without a message. Returns its
    /// number, or `None` if the generation ended in the meantime.
    pub fn commit_placement(&mut self) -> Result<Option<u64>, TransportError> {
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }
        Ok(self.is_generation_open().then(|| self.start_placement()))
    }

    /// Records that the last message also places guest memory. Returns the
    /// number of the placement.
    pub fn add_placement(&mut self) -> u64 {
        let placement = self.start_placement();
        self.message_placements.insert(self.committed, placement);
        placement
    }

    fn start_placement(&mut self) -> u64 {
        self.started_placements += 1;
        self.placements.insert(self.started_placements, None);
        self.started_placements
    }

    /// Records that guest memory is visible on the peer.
    pub fn on_placed(&mut self, placement: u64, wakes: &mut WakeList) {
        wakes.extend(self.placements.remove(&placement).flatten());
        self.wake_reached(wakes);
    }

    /// Like [`Self::on_placed`], for the guest memory of a message.
    pub fn on_message_placed(&mut self, sequence: u64, wakes: &mut WakeList) {
        if let Some(placement) = self.message_placements.remove(&sequence) {
            self.on_placed(placement, wakes);
        }
    }

    /// Checks whether guest memory is visible on the peer. Registers `waker` if
    /// not.
    pub fn poll_placed(
        &mut self,
        placement: u64,
        waker: &Waker,
    ) -> Poll<Result<(), TransportError>> {
        // A placement that the backend dropped stays here, and its channel has
        // failed.
        let Some(waiter) = self.placements.get_mut(&placement) else {
            return Poll::Ready(Ok(()));
        };
        if let Some(error) = &self.failure {
            return Poll::Ready(Err(error.clone()));
        }
        *waiter = Some(waker.clone());
        Poll::Pending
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
            placement: self.started_placements,
        }
    }

    fn is_complete(&self, cutoff: Cutoff) -> bool {
        self.processed_through >= cutoff.sequence
            && self
                .requests
                .first_key_value()
                .is_none_or(|(&sequence, _)| sequence > cutoff.sequence)
            && self
                .placements
                .first_key_value()
                .is_none_or(|(&placement, _)| placement > cutoff.placement)
    }

    fn is_reached(&self, target: Target) -> bool {
        match target {
            Target::Cutoff(cutoff) => self.is_complete(cutoff),
            // The cutoff of a generation is the one of the first entry that
            // contains it.
            Target::Generation(generation) => {
                self.ended >= Some(generation)
                    && self
                        .incomplete
                        .iter()
                        .find(|entry| entry.through >= generation)
                        .is_none_or(|entry| self.is_complete(entry.cutoff))
            }
        }
    }

    /// Returns how far a generation is, including the ones before it.
    pub fn generation_progress(&self, generation: u64) -> GenerationProgress {
        if self.failure.is_some() {
            return GenerationProgress::Failed;
        }
        if self.is_reached(Target::Generation(generation)) {
            return GenerationProgress::Complete;
        }
        let entry = |entry: &&EndedGenerations| entry.through >= generation;
        match self.incomplete.iter().find(entry) {
            None => GenerationProgress::NotEnded,
            Some(entry) => {
                let last = entry.cutoff.sequence;
                GenerationProgress::InFlight {
                    messages: last.saturating_sub(self.processed_through),
                    requests: self.requests.range(..=last).count(),
                    placements: self.placements.range(..=entry.cutoff.placement).count(),
                }
            }
        }
    }

    /// Returns the generation that is about to start.
    pub fn pending_generation(&self) -> Option<u64> {
        self.barrier.as_ref().map(|barrier| barrier.generation)
    }

    fn wake_reached(&mut self, wakes: &mut WakeList) {
        while let Some(entry) = self.incomplete.front()
            && self.is_complete(entry.cutoff)
        {
            self.incomplete.pop_front();
        }
        for (target, waiter) in &self.target_waiters {
            if self.is_reached(*target) {
                wakes.push(waiter.waker.clone());
            }
        }
    }

    /// Waits until `target` is reached. `waiter` is the state of the caller
    /// between calls.
    ///
    /// The caller must call [`Self::cancel_reached`] if it does not wait until
    /// this returns.
    pub fn poll_reached(
        &mut self,
        target: Target,
        waiter: &mut Option<u64>,
        waker: &Waker,
    ) -> Poll<Result<(), TransportError>> {
        // A failed channel never satisfies a barrier, because its data can be
        // incomplete.
        let is_barrier = matches!(target, Target::Generation(_));
        let result = if let Some(error) = self.failure.as_ref().filter(|_| is_barrier) {
            Err(error.clone())
        } else if self.is_reached(target) {
            Ok(())
        } else if let Some(error) = &self.failure {
            Err(error.clone())
        } else {
            let position = self
                .target_waiters
                .iter()
                .position(|(_, w)| Some(w.id) == *waiter);
            match position {
                Some(position) => self.target_waiters[position].1.waker.clone_from(waker),
                None => {
                    let new = self.new_waiter(waker, false);
                    *waiter = Some(new.id);
                    self.target_waiters.push((target, new));
                }
            }
            return Poll::Pending;
        };
        if let Some(id) = waiter.take() {
            self.cancel_reached(id);
        }
        Poll::Ready(result)
    }

    /// Ends a wait for a target.
    pub fn cancel_reached(&mut self, id: u64) {
        self.target_waiters.retain(|(_, waiter)| waiter.id != id);
    }

    // --- Generations ---

    /// Ends all generations up to `generation`. Later messages belong to a
    /// later generation. Does nothing if the generation is ended already.
    pub fn end_generation(&mut self, generation: u64, wakes: &mut WakeList) {
        if self.ended >= Some(generation) {
            return;
        }
        self.ended = Some(generation);
        self.incomplete.push_back(EndedGenerations {
            through: generation,
            cutoff: self.cutoff(),
        });
        self.wake_reached(wakes);
    }

    /// Prepares the start of a generation, and ends the ones before it. All
    /// messages now wait for [`Self::open_generation`].
    pub fn start_barrier(
        &mut self,
        generation: u64,
        wakes: &mut WakeList,
    ) -> Result<(), TransportError> {
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }
        if self.barrier.is_some() {
            return Err(TransportError::InvalidArgument(
                "another generation is about to start",
            ));
        }
        if generation <= self.generation || Some(generation) <= self.ended {
            return Err(TransportError::InvalidArgument(
                "generations must increase, and an ended one cannot start",
            ));
        }
        self.end_generation(generation - 1, wakes);
        self.barrier = Some(Barrier {
            generation,
            waker: None,
        });
        Ok(())
    }

    pub fn has_barrier(&self) -> bool {
        self.barrier.is_some()
    }

    /// Checks whether the channel failed or closed while its barrier is
    /// pending. Registers `waker` for this event.
    pub fn check_barrier(&mut self, waker: &Waker) -> Result<(), TransportError> {
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }
        let barrier = self.barrier.as_mut().expect("a barrier is pending");
        barrier.waker = Some(waker.clone());
        Ok(())
    }

    /// Starts the generation of the pending barrier.
    pub fn open_generation(&mut self, wakes: &mut WakeList) {
        let barrier = self.barrier.take().expect("a barrier is pending");
        self.generation = barrier.generation;
        self.wake_next(wakes);
    }

    /// Withdraws the pending barrier. The messages that wait for it fail. The
    /// generations that it ended stay ended.
    pub fn withdraw_barrier(&mut self, wakes: &mut WakeList) {
        self.barrier = None;
        for waiter in &mut self.waiters {
            waiter.cancelled = true;
            wakes.push(waiter.waker.clone());
        }
    }

    /// Records that another channel waits for the end of generations.
    pub fn request_generation_end(&mut self, request: GenerationRequest, wakes: &mut WakeList) {
        let through = Some(request.end_through);
        let current = self.generation_request.map(|request| request.end_through);
        if through > self.ended && through > current {
            self.generation_request = Some(request);
            wakes.extend(self.request_waiters.drain(..));
        }
    }

    /// Returns the highest request.
    pub fn generation_request(&self) -> Option<GenerationRequest> {
        self.generation_request
    }

    /// Waits for a request to end a generation after `last`.
    pub fn poll_generation_request(
        &mut self,
        last: Option<u64>,
        waker: &Waker,
    ) -> Poll<Result<GenerationRequest, TransportError>> {
        if let Some(error) = &self.closed {
            return Poll::Ready(Err(error.clone()));
        }
        if let Some(request) = self.generation_request
            && Some(request.end_through) > last
        {
            return Poll::Ready(Ok(request));
        }
        register(&mut self.request_waiters, waker);
        Poll::Pending
    }

    /// Waits until no more messages are accepted.
    pub fn poll_closed(&mut self, waker: &Waker) -> Poll<TransportError> {
        if let Some(error) = &self.closed {
            return Poll::Ready(error.clone());
        }
        // These wakers are also called when the direction closes.
        register(&mut self.request_waiters, waker);
        Poll::Pending
    }

    /// Returns whether no barrier can wait for this channel any more.
    pub fn is_finished(&self) -> bool {
        self.ended == Some(u64::MAX) && self.incomplete.is_empty() && self.failure.is_none()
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

    /// Wakes the operations that end when no more messages are accepted.
    fn wake_closed(&mut self, wakes: &mut WakeList) {
        wakes.extend(self.waiters.drain(..).map(|waiter| waiter.waker));
        wakes.extend(self.request_waiters.drain(..));
        wakes.extend(self.barrier.as_mut().and_then(|b| b.waker.take()));
    }

    /// Stops accepting messages. The messages in flight are still processed.
    pub fn close(&mut self, error: TransportError, wakes: &mut WakeList) {
        self.closed.get_or_insert(error);
        self.end_generation(u64::MAX, wakes);
        self.wake_closed(wakes);
    }

    /// Fails all operations except for requests that the peer still answers.
    pub fn fail(&mut self, error: TransportError, wakes: &mut WakeList) {
        self.closed = Some(error.clone());
        self.failure.get_or_insert(error);
        self.wake_closed(wakes);
        wakes.extend(self.in_flight.iter_mut().filter_map(|m| m.waker.take()));
        wakes.extend(self.placements.values_mut().filter_map(Option::take));
        wakes.extend(self.target_waiters.iter().map(|(_, w)| w.waker.clone()));
    }

    /// Ends all requests for their callers. The peer can still answer them.
    pub fn abort_requests(&mut self, error: &TransportError, wakes: &mut WakeList) {
        for (&sequence, request) in &mut self.requests {
            if !std::mem::replace(&mut request.abandoned, true) {
                let outcome = Outcome::Failed(error.clone());
                self.outcomes.insert(sequence, outcome);
                wakes.extend(request.waker.take());
            }
        }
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
                state.commit(&mut None, &mut wakes).unwrap()
            }
            Poll::Pending => {
                state.cancel_wait(waiter.unwrap(), &mut wakes);
                None
            }
        }
    }

    /// Checks a target without waiting for it. An error counts as reached.
    fn is_reached(state: &mut SendState<()>, target: Target) -> bool {
        let mut waiter = None;
        let result = state.poll_reached(target, &mut waiter, noop());
        if let Some(id) = waiter {
            state.cancel_reached(id);
        }
        result.is_ready()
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
        let reached = |state: &mut SendState<()>, cutoff| is_reached(state, Target::Cutoff(cutoff));
        assert!(state.poll_reserve(&mut None, noop(), &mut wakes).is_ready());
        let request = state.commit(&mut Some(()), &mut wakes).unwrap().unwrap();
        let request = request.sequence;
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
        state.commit(&mut Some(()), &mut wakes).unwrap().unwrap();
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
            state.commit(&mut None, &mut wakes),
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

    #[test]
    fn placements_count_for_cutoffs_and_generations() {
        let mut state = SendState::new(1);
        let mut wakes = WakeList::new();
        try_send(&mut state).unwrap();
        let first = state.add_placement();
        state.on_wire(1);
        // A placement alone needs no credit, but keeps its place in the order.
        let mut message = None;
        assert!(
            state
                .poll_reserve(&mut message, noop(), &mut wakes)
                .is_pending()
        );
        let mut placement = None;
        assert!(
            state
                .poll_place(&mut placement, noop(), &mut wakes)
                .is_pending()
        );
        state.cancel_wait(message.unwrap(), &mut wakes);
        assert!(
            state
                .poll_place(&mut placement, noop(), &mut wakes)
                .is_ready()
        );
        let second = state.commit_placement().unwrap().unwrap();
        let cutoff = Target::Cutoff(state.cutoff());
        state.end_generation(0, &mut wakes);
        assert!(state.poll_place(&mut None, noop(), &mut wakes).is_pending());
        assert_eq!(state.commit_placement().unwrap(), None);

        // The acknowledgement does not cover the placement.
        ack(&mut state, 1).unwrap();
        assert!(state.poll_processed(1, noop()).is_ready());
        assert!(state.poll_placed(first, noop()).is_pending());
        state.on_placed(second, &mut wakes);
        assert!(state.poll_placed(second, noop()).is_ready());
        assert!(!is_reached(&mut state, cutoff));
        assert_eq!(
            state.generation_progress(0),
            GenerationProgress::InFlight {
                messages: 0,
                requests: 0,
                placements: 1
            }
        );
        state.on_message_placed(1, &mut wakes);
        assert!(state.poll_placed(first, noop()).is_ready());
        assert!(is_reached(&mut state, cutoff));
        assert!(is_reached(&mut state, Target::Generation(0)));

        // A failure ends the wait for a placement that is never reported.
        let mut state = SendState::<()>::new(1);
        let placement = state.commit_placement().unwrap().unwrap();
        state.fail(TransportError::ChannelReset, &mut wakes);
        assert!(matches!(
            state.poll_placed(placement, noop()),
            Poll::Ready(Err(TransportError::ChannelReset))
        ));
        assert!(state.commit_placement().is_err());
    }

    #[test]
    fn generation_is_complete_when_it_ended_and_is_processed() {
        let mut state = SendState::new(8);
        let mut wakes = WakeList::new();
        let generation = Target::Generation;
        assert_eq!(try_send(&mut state).unwrap().generation, 0);
        state.on_wire(1);
        ack(&mut state, 1).unwrap();
        // More messages can follow.
        assert!(!is_reached(&mut state, generation(0)));

        try_send(&mut state).unwrap();
        state.end_generation(0, &mut wakes);
        assert!(try_send(&mut state).is_none());
        assert!(!is_reached(&mut state, generation(0)));
        state.on_wire(2);
        ack(&mut state, 2).unwrap();
        assert!(is_reached(&mut state, generation(0)));
        assert!(!is_reached(&mut state, generation(1)));

        // Generations 1 and 2 are skipped, so they end with the cutoff of 0.
        state.start_barrier(3, &mut wakes).unwrap();
        assert!(is_reached(&mut state, generation(2)));
        assert!(try_send(&mut state).is_none());
        state.open_generation(&mut wakes);
        assert_eq!(try_send(&mut state).unwrap().generation, 3);
        // The later message does not change the earlier cutoffs.
        assert!(is_reached(&mut state, generation(2)));
        state.end_generation(5, &mut wakes);
        state.end_generation(4, &mut wakes);
        assert!(!is_reached(&mut state, generation(3)));
        assert!(!is_reached(&mut state, generation(5)));
        state.on_wire(3);
        ack(&mut state, 3).unwrap();
        assert!(is_reached(&mut state, generation(5)));
        assert!(!is_reached(&mut state, generation(6)));
    }

    #[test]
    fn generations_only_increase() {
        let mut state = SendState::<()>::new(1);
        let mut wakes = WakeList::new();
        let invalid = |result| matches!(result, Err(TransportError::InvalidArgument(_)));
        assert!(invalid(state.start_barrier(0, &mut wakes)));
        state.end_generation(2, &mut wakes);
        assert!(invalid(state.start_barrier(2, &mut wakes)));
        state.start_barrier(3, &mut wakes).unwrap();
        // Only one at a time.
        assert!(invalid(state.start_barrier(4, &mut wakes)));
        state.open_generation(&mut wakes);
        assert!(invalid(state.start_barrier(3, &mut wakes)));
        state.start_barrier(u64::MAX, &mut wakes).unwrap();
    }

    #[test]
    fn credit_of_an_ended_generation_is_released() {
        let mut state = SendState::new(1);
        let mut wakes = WakeList::new();
        assert!(state.poll_reserve(&mut None, noop(), &mut wakes).is_ready());
        state.end_generation(0, &mut wakes);
        let mut request = Some(());
        assert_eq!(state.commit(&mut request, &mut wakes).unwrap(), None);
        // The buffer for the response stays with the caller.
        assert!(request.is_some());
        state.start_barrier(1, &mut wakes).unwrap();
        state.open_generation(&mut wakes);
        let commit = try_send(&mut state).unwrap();
        assert_eq!((commit.sequence, commit.generation), (1, 1));
    }

    #[test]
    fn withdrawn_barrier_cancels_the_messages_that_wait_for_it() {
        let mut state = SendState::<()>::new(1);
        let mut wakes = WakeList::new();
        state.start_barrier(1, &mut wakes).unwrap();
        let mut early = None;
        assert!(
            state
                .poll_reserve(&mut early, noop(), &mut wakes)
                .is_pending()
        );
        state.withdraw_barrier(&mut wakes);
        // This one waits for the next barrier.
        let mut late = None;
        assert!(
            state
                .poll_reserve(&mut late, noop(), &mut wakes)
                .is_pending()
        );
        assert!(matches!(
            state.poll_reserve(&mut early, noop(), &mut wakes),
            Poll::Ready(Err(TransportError::Cancelled))
        ));
        // The generation that the barrier ended stays ended.
        assert!(is_reached(&mut state, Target::Generation(0)));
        state.start_barrier(1, &mut wakes).unwrap();
        state.open_generation(&mut wakes);
        assert!(state.poll_reserve(&mut late, noop(), &mut wakes).is_ready());
    }
}

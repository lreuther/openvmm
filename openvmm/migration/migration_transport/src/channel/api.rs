// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The public interface of a channel.

use super::ChannelShared;
use super::SendClose;
use super::frames::Admitted;
use super::frames::Payload;
use super::frames::Resources;
use crate::ChannelId;
use crate::ChannelKey;
use crate::ChannelStats;
use crate::Message;
use crate::SendBuffer;
use crate::SendOptions;
use crate::TransportError;
use crate::backend::SendPermit;
use crate::buffer::BufferPool;
use crate::buffer::PoolBuffer;
use crate::sync::receive::Arrival;
use crate::sync::send::Commit;
use crate::sync::send::Cutoff;
use crate::sync::send::Outcome;
use crate::sync::send::Target;
use crate::wake::WakeList;
use futures::future::Either;
use inspect_counters::SharedCounter;
use migration_transport_protocol::control::CloseMode;
use pal_async::timer::Instant;
use std::fmt;
use std::fmt::Debug;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

/// The code of messages that the receiver dropped without processing them.
pub const ABANDONED: u32 = u32::MAX;

/// An open channel.
///
/// Both directions are independent. Dropping the channel resets it: messages
/// in flight can be lost.
#[derive(Debug)]
pub struct Channel {
    sender: ChannelSender,
    receiver: ChannelReceiver,
}

impl Channel {
    pub(super) fn new(channel: Arc<ChannelShared>) -> Self {
        tracing::debug!(parent: &channel.span, "channel is open");
        Self {
            sender: ChannelSender(Arc::new(SenderHandle(channel.clone()))),
            receiver: ChannelReceiver(channel),
        }
    }

    /// Returns the ID.
    pub fn id(&self) -> ChannelId {
        self.receiver.0.id
    }

    /// Returns the key.
    pub fn key(&self) -> &ChannelKey {
        &self.receiver.0.key
    }

    /// Returns statistics of both directions.
    pub fn stats(&self) -> ChannelStats {
        self.receiver.0.stats()
    }

    /// Splits the channel into its directions.
    pub fn split(self) -> (ChannelSender, ChannelReceiver) {
        (self.sender, self.receiver)
    }

    /// Closes both directions gracefully.
    ///
    /// Waits until the peer processed all messages and closed its direction.
    /// Messages of the peer that arrive in the meantime are not processed, and
    /// cause an error on both nodes.
    pub async fn close(mut self) -> Result<(), TransportError> {
        self.sender.finish().await?;
        match self.receiver.recv().await? {
            None => Ok(()),
            Some(_message) => Err(TransportError::ChannelReset),
        }
    }
}

/// The sending direction of a channel.
///
/// Clones share the direction. All methods can be called concurrently. If the
/// last clone is dropped without a call of [`finish`](Self::finish), the
/// direction is reset.
#[derive(Clone)]
pub struct ChannelSender(Arc<SenderHandle>);

struct SenderHandle(Arc<ChannelShared>);

impl Drop for SenderHandle {
    fn drop(&mut self) {
        self.0.reset_send(TransportError::ChannelReset);
    }
}

impl Debug for ChannelSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ChannelSender")
            .field(&self.channel().key)
            .finish()
    }
}

impl ChannelSender {
    pub(super) fn channel(&self) -> &Arc<ChannelShared> {
        &self.0.0
    }

    /// Returns the ID of the channel.
    pub fn id(&self) -> ChannelId {
        self.channel().id
    }

    /// Returns statistics of both directions of the channel.
    pub fn stats(&self) -> ChannelStats {
        self.channel().stats()
    }

    /// Returns the maximum size of a message.
    pub fn max_message_size(&self) -> usize {
        self.channel().peer().receive.buffer_size as usize
    }

    /// Waits for a send buffer.
    pub async fn alloc(&self) -> Result<SendBuffer, TransportError> {
        let channel = self.channel();
        let pool = channel
            .peer()
            .send_pool
            .as_ref()
            .ok_or(TransportError::InvalidArgument(
                "the channel has no send buffers",
            ))?;
        let buffer = pool.acquire().await.map_err(|_| channel.send_error())?;
        Ok(SendBuffer::new(buffer))
    }

    /// Sends a message.
    ///
    /// Completes when the message has its place in the sequence of the channel.
    /// Waits while the peer has no free receive buffer. The returned ticket
    /// reports when the peer has processed the message.
    ///
    /// The user of the peer can wait here at the same time. Both nodes must
    /// therefore continue to receive messages while they wait, or they can block
    /// each other.
    ///
    /// If the future is dropped before it completes, nothing is sent.
    pub async fn send(
        &self,
        message: Message<'_>,
        options: &SendOptions,
    ) -> Result<SendTicket, TransportError> {
        let channel = self.channel();
        let payload = channel
            .prepare(message, channel.peer().send_pool.as_ref())
            .await?;
        if payload.is_placement() {
            let (placement, permit) = channel.admit_placement().await?;
            channel.send_placement(placement, permit, payload);
            return Ok(SendTicket {
                channel: channel.clone(),
                sequence: None,
                placement: Some(placement),
            });
        }
        let (admitted, placement) = channel.admit(&mut None, &payload, options).await?;
        let sequence = admitted.commit.sequence;
        channel.send_message(admitted, false, payload, options);
        Ok(SendTicket {
            channel: channel.clone(),
            sequence: Some(sequence),
            placement,
        })
    }

    /// Sends a request and waits for its response.
    ///
    /// Fails with [`TransportError::NoResponse`] if the peer processed the
    /// request without a response. Needs response buffers, see
    /// [`ReceiveConfig::response_buffers`](crate::ReceiveConfig::response_buffers).
    ///
    /// If the future is dropped after the request was sent, the peer still
    /// processes it, and the response is discarded.
    pub async fn request(
        &self,
        message: Message<'_>,
        options: &SendOptions,
    ) -> Result<ReceivedMessage, TransportError> {
        let channel = self.channel();
        let responses = channel
            .response_pool
            .as_ref()
            .ok_or(TransportError::InvalidArgument(
                "the channel has no response buffers",
            ))?;
        if let Some(error) = channel.state.lock().send.closed() {
            return Err(error.clone());
        }
        let mut response = ResponseGuard {
            channel,
            buffer: None,
        };
        let buffer = responses.acquire().await;
        response.buffer = Some(buffer.map_err(|_| channel.send_error())?);
        let payload = channel
            .prepare(message, channel.peer().send_pool.as_ref())
            .await?;
        let (admitted, _) = channel
            .admit(&mut response.buffer, &payload, options)
            .await?;
        let sequence = admitted.commit.sequence;
        channel.send_message(admitted, true, payload, options);

        let request = PendingRequest { channel, sequence };
        let outcome =
            poll_fn(|cx| channel.state.lock().send.poll_outcome(sequence, cx.waker())).await;
        drop(request);
        match outcome {
            Outcome::Response { buffer, len } => Ok(ReceivedMessage {
                channel: channel.clone(),
                buffer: Some(buffer),
                len,
                sequence,
                generation: 0,
                kind: MessageKind::Response,
            }),
            Outcome::Status(0) => Err(TransportError::NoResponse),
            Outcome::Status(code) => Err(TransportError::PeerRejected { code, sequence }),
            Outcome::Failed(error) => Err(error),
        }
    }

    /// Waits until the peer processed all messages and answered all requests
    /// that were sent before this call.
    pub async fn flush(&self) -> Result<(), TransportError> {
        let cutoff = self.channel().state.lock().send.cutoff();
        CutoffWait::new(self.channel(), cutoff).await
    }

    /// Closes the direction gracefully.
    ///
    /// Later messages fail immediately. Completes when the peer processed all
    /// earlier messages. If the future is dropped, the direction accepts no
    /// more messages, and another call can complete it.
    pub async fn finish(&self) -> Result<(), TransportError> {
        self.channel().finish().await
    }
}

impl ChannelShared {
    /// Waits for `future`, or until the channel accepts no more messages.
    async fn unless_closed<T>(&self, future: impl Future<Output = T>) -> Result<T, TransportError> {
        let closed = poll_fn(|cx| self.state.lock().send.poll_closed(cx.waker()));
        match futures::future::select(pin!(future), closed).await {
            Either::Left((result, _)) => Ok(result),
            Either::Right((error, _)) => Err(error),
        }
    }

    /// Waits until guest memory can be placed without a message. Returns the
    /// number of the placement.
    async fn admit_placement(&self) -> Result<(u64, SendPermit), TransportError> {
        loop {
            Admission::new(self, false).await?;
            let permit = self
                .unless_closed(self.io().acquire_placement_permit(self.id))
                .await?
                .map_err(|_| self.send_error())?;
            let mut state = self.state.lock();
            if let Some(placement) = state.send.commit_placement()? {
                state.tokens += 1;
                return Ok((placement, permit));
            }
        }
    }

    /// Waits until a message can be sent, and assigns its place in the sequence
    /// of the channel. Takes `response` if it returns a value. Also returns the
    /// number of the placement, if the message places guest memory.
    async fn admit(
        &self,
        response: &mut Option<PoolBuffer>,
        payload: &Payload,
        options: &SendOptions,
    ) -> Result<(Admitted, Option<u64>), TransportError> {
        loop {
            Admission::new(self, true).await?;
            let credit = Credit {
                channel: Some(self),
            };
            let permit = if self.core.negotiated().backend_credits {
                let permit = self.io().acquire_send_permit(self.id);
                let permit = self.unless_closed(permit).await?;
                Some(permit.map_err(|_| self.send_error())?)
            } else {
                None
            };
            // All channels share the slots, so they are taken last. A connection
            // that makes no progress can hold them for a long time.
            let slots = self.acquire_slots(payload, options);
            let slots = self.unless_closed(slots).await??;
            if let Some((commit, placement)) = credit.commit(response, payload.places_memory())? {
                let resources = Resources { slots, permit };
                return Ok((Admitted { commit, resources }, placement));
            }
        }
    }

    /// Closes the sending direction gracefully.
    pub(super) async fn finish(self: &Arc<Self>) -> Result<(), TransportError> {
        let cutoff = {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            if state.is_silent()
                && let Some(error) = state.send.closed()
            {
                return Err(error.clone());
            }
            if state.send_close == SendClose::Open {
                state.send_close = SendClose::Finishing;
                state.send.close(TransportError::ChannelClosed, &mut wakes);
            }
            state.send.cutoff()
        };
        CutoffWait::new(self, cutoff).await?;
        let transmitted = {
            let mut state = self.state.lock();
            if state.send_close != SendClose::Finishing {
                // Another call completed the close.
                return Ok(());
            }
            state.send_close = SendClose::Closed;
            state.send.committed()
        };
        self.send_close_frame(CloseMode::Graceful, transmitted);
        Ok(())
    }
}

/// Reports when the peer has processed a message.
///
/// Dropping it has no effect on the message.
#[must_use = "the message is sent, but the ticket reports whether the peer processed it"]
pub struct SendTicket {
    channel: Arc<ChannelShared>,
    /// `None` for guest memory without a message.
    sequence: Option<u64>,
    /// The placement of guest memory, if there is one.
    placement: Option<u64>,
}

impl Debug for SendTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendTicket")
            .field("sequence", &self.sequence)
            .finish_non_exhaustive()
    }
}

impl SendTicket {
    /// Returns the sequence number of the message, or `None` if it consists only
    /// of guest memory that is placed directly.
    pub fn sequence(&self) -> Option<u64> {
        self.sequence
    }

    /// Waits until the peer has processed the message, and guest memory that is
    /// placed directly is visible on the peer.
    pub async fn completed(self) -> Result<(), TransportError> {
        poll_fn(|cx| {
            let mut state = self.channel.state.lock();
            if let Some(sequence) = self.sequence {
                std::task::ready!(state.send.poll_processed(sequence, cx.waker()))?;
            }
            match self.placement {
                Some(placement) => state.send.poll_placed(placement, cx.waker()),
                None => Poll::Ready(Ok(())),
            }
        })
        .await
    }
}

/// The receiving direction of a channel.
///
/// Dropping it abandons all messages that arrive later.
pub struct ChannelReceiver(Arc<ChannelShared>);

impl Debug for ChannelReceiver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ChannelReceiver").field(&self.0.key).finish()
    }
}

impl Drop for ChannelReceiver {
    fn drop(&mut self) {
        self.0.abandon_receive();
    }
}

impl ChannelReceiver {
    /// Returns the ID of the channel.
    pub fn id(&self) -> ChannelId {
        self.0.id
    }

    /// Returns statistics of both directions of the channel.
    pub fn stats(&self) -> ChannelStats {
        self.0.stats()
    }

    /// Waits for the next message. Returns `None` after the peer closed its
    /// direction gracefully.
    ///
    /// With in-order delivery, the next message is delivered only after the
    /// previous one was settled. If the future is dropped, no message is lost.
    pub async fn recv(&mut self) -> Result<Option<ReceivedMessage>, TransportError> {
        let arrival = poll_fn(|cx| self.0.state.lock().receive.poll_receive(cx.waker())).await?;
        Ok(arrival.map(|arrival| ReceivedMessage::new(self.0.clone(), arrival)))
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum MessageKind {
    Data,
    Request,
    Response,
}

/// A received message.
///
/// The receiver settles it with one of the methods that consume it. This also
/// returns the buffer to the channel. A message that is dropped counts as
/// rejected with the code [`ABANDONED`].
pub struct ReceivedMessage {
    channel: Arc<ChannelShared>,
    /// `None` after the message is settled.
    buffer: Option<PoolBuffer>,
    len: usize,
    sequence: u64,
    generation: u64,
    kind: MessageKind,
}

impl Debug for ReceivedMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReceivedMessage")
            .field("sequence", &self.sequence)
            .field("generation", &self.generation)
            .field("kind", &self.kind)
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl ReceivedMessage {
    fn new(channel: Arc<ChannelShared>, arrival: Arrival<PoolBuffer>) -> Self {
        Self {
            channel,
            buffer: Some(arrival.buffer),
            len: arrival.len,
            sequence: arrival.sequence,
            generation: arrival.generation,
            kind: if arrival.is_request {
                MessageKind::Request
            } else {
                MessageKind::Data
            },
        }
    }

    /// Returns the content.
    pub fn data(&self) -> &[u8] {
        self.buffer
            .as_ref()
            .map_or(&[], |buffer| &buffer[..self.len])
    }

    /// Returns the sequence number. A response has the one of its request.
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Returns the generation in which the message was sent.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Returns whether the peer waits for a response.
    pub fn is_request(&self) -> bool {
        self.kind == MessageKind::Request
    }

    fn settle(&mut self, data: impl FnOnce(&Arc<ChannelShared>, u64), status: u32) {
        // The buffer must be free before the peer can use the credit.
        if self.buffer.take().is_none() {
            return;
        }
        match self.kind {
            MessageKind::Data => data(&self.channel, self.sequence),
            MessageKind::Request => self.channel.send_status(self.sequence, status),
            MessageKind::Response => {}
        }
        self.channel.check_unbound();
    }

    /// Reports that the message was processed. A request ends without a
    /// response.
    pub fn ack(mut self) {
        self.settle(|channel, sequence| channel.processed(sequence, false), 0);
    }

    /// Like [`ack`](Self::ack), but the peer learns of it as soon as possible.
    pub fn ack_now(mut self) {
        self.settle(|channel, sequence| channel.processed(sequence, true), 0);
    }

    /// Reports that the message could not be processed.
    ///
    /// This fails the direction in which the message was sent, or only the
    /// request. `code` must not be 0, because this means success for a request;
    /// 0 is replaced by [`ABANDONED`].
    pub fn reject(mut self, code: u32) {
        let code = if code == 0 { ABANDONED } else { code };
        self.settle(
            |channel, sequence| channel.reject_data(sequence, code),
            code,
        );
    }

    /// Answers a request.
    ///
    /// If this fails or the future is dropped, the request counts as rejected
    /// with the code [`ABANDONED`].
    pub async fn respond(
        mut self,
        message: Message<'_>,
        options: &SendOptions,
    ) -> Result<(), TransportError> {
        if self.kind != MessageKind::Request {
            return Err(TransportError::InvalidArgument(
                "the message is not a request",
            ));
        }
        let channel = self.channel.clone();
        let payload = channel
            .prepare(message, channel.peer().terminal_pool.as_ref())
            .await?;
        if payload.places_memory() {
            return Err(TransportError::InvalidArgument(
                "a response cannot place guest memory",
            ));
        }
        let slots = channel.acquire_slots(&payload, options).await?;
        if channel.state.lock().is_silent() {
            return Err(channel.send_error());
        }
        if self.buffer.take().is_some() {
            channel.send_response(self.sequence, payload, slots);
        }
        channel.check_unbound();
        Ok(())
    }
}

impl Drop for ReceivedMessage {
    fn drop(&mut self) {
        self.settle(
            |channel, sequence| channel.reject_data(sequence, ABANDONED),
            ABANDONED,
        );
    }
}

/// Waits for the turn of a message, and for its credit.
///
/// If it needs a credit, the caller must create a [`Credit`] immediately.
struct Admission<'a> {
    channel: &'a ChannelShared,
    needs_credit: bool,
    waiter: Option<u64>,
    /// When the wait began, and the counter for its duration.
    waiting: Option<(Instant, &'a SharedCounter)>,
}

impl<'a> Admission<'a> {
    fn new(channel: &'a ChannelShared, needs_credit: bool) -> Self {
        Self {
            channel,
            needs_credit,
            waiter: None,
            waiting: None,
        }
    }
}

impl Future for Admission<'_> {
    type Output = Result<(), TransportError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut wakes = WakeList::new();
        let mut state = this.channel.state.lock();
        let send = &mut state.send;
        let result = if this.needs_credit {
            send.poll_reserve(&mut this.waiter, cx.waker(), &mut wakes)
        } else {
            send.poll_place(&mut this.waiter, cx.waker(), &mut wakes)
        };
        if result.is_pending() && this.waiting.is_none() {
            let counters = &this.channel.counters;
            let counter = if state.send.is_generation_open() {
                &counters.credit_wait_ns
            } else {
                &counters.generation_wait_ns
            };
            this.waiting = Some((Instant::now(), counter));
        }
        result
    }
}

/// The right to send one message.
struct Credit<'a> {
    channel: Option<&'a ChannelShared>,
}

impl Credit<'_> {
    /// Returns `None` if the message must wait again. Otherwise, also returns
    /// the number of the placement, if the message places guest memory.
    fn commit(
        mut self,
        response: &mut Option<PoolBuffer>,
        places_memory: bool,
    ) -> Result<Option<(Commit, Option<u64>)>, TransportError> {
        let channel = self.channel.take().expect("credit is used once");
        let mut wakes = WakeList::new();
        let mut state = channel.state.lock();
        let Some(commit) = state.send.commit(response, &mut wakes)? else {
            return Ok(None);
        };
        state.tokens += 1;
        let placement = places_memory.then(|| state.send.add_placement());
        Ok(Some((commit, placement)))
    }
}

impl Drop for Credit<'_> {
    fn drop(&mut self) {
        if let Some(channel) = self.channel {
            let mut wakes = WakeList::new();
            let mut state = channel.state.lock();
            state.send.release(&mut wakes);
        }
    }
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        if let Some((start, counter)) = self.waiting {
            let elapsed = Instant::now().saturating_sub(start);
            counter.add(elapsed.as_nanos() as u64);
        }
        if let Some(waiter) = self.waiter {
            let mut wakes = WakeList::new();
            let mut state = self.channel.state.lock();
            state.send.cancel_wait(waiter, &mut wakes);
        }
    }
}

/// Waits until all operations before a cutoff are complete.
struct CutoffWait<'a> {
    channel: &'a ChannelShared,
    cutoff: Cutoff,
    waiter: Option<u64>,
}

impl<'a> CutoffWait<'a> {
    fn new(channel: &'a ChannelShared, cutoff: Cutoff) -> Self {
        Self {
            channel,
            cutoff,
            waiter: None,
        }
    }
}

impl Future for CutoffWait<'_> {
    type Output = Result<(), TransportError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut state = this.channel.state.lock();
        let target = Target::Cutoff(this.cutoff);
        state
            .send
            .poll_reached(target, &mut this.waiter, cx.waker())
    }
}

impl Drop for CutoffWait<'_> {
    fn drop(&mut self) {
        if let Some(waiter) = self.waiter {
            self.channel.state.lock().send.cancel_reached(waiter);
        }
    }
}

/// Records that the caller of a request does not wait any more.
struct PendingRequest<'a> {
    channel: &'a ChannelShared,
    sequence: u64,
}

impl Drop for PendingRequest<'_> {
    fn drop(&mut self) {
        self.channel
            .state
            .lock()
            .send
            .abandon_request(self.sequence);
        // This can return a response buffer.
        self.channel.check_unbound();
    }
}

/// The response buffer of a request that is not sent yet.
///
/// Create it before the wait for the buffer: a wait that ends early can also
/// return a buffer, and the channel can only be released when all are back.
struct ResponseGuard<'a> {
    channel: &'a ChannelShared,
    buffer: Option<PoolBuffer>,
}

impl Drop for ResponseGuard<'_> {
    fn drop(&mut self) {
        self.buffer = None;
        self.channel.check_unbound();
    }
}

impl BufferPool {
    /// Returns the size of all buffers, in bytes.
    pub(crate) fn total_bytes(&self) -> u64 {
        crate::buffer::BufferClass {
            buffer_size: self.buffer_size() as u32,
            count: self.count() as u32,
            usage: crate::buffer::BufferUsage::Send,
        }
        .total_bytes()
    }
}

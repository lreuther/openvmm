// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Data frames of a channel.

use super::ABANDONED;
use super::ChannelShared;
use crate::ChannelConfig;
use crate::ChannelViolation;
use crate::CompressionOverride;
use crate::GuestMemoryMode;
use crate::Message;
use crate::ProtocolError;
use crate::Segment;
use crate::SendOptions;
use crate::TrafficClass;
use crate::TransportError;
use crate::backend::BackendError;
use crate::backend::CompletionToken;
use crate::backend::InboundPayload;
use crate::backend::InboundTarget;
use crate::backend::OutboundFrame;
use crate::backend::Piece;
use crate::backend::SendPermit;
use crate::buffer::BufferPool;
use crate::buffer::PoolBuffer;
use crate::codec::OutputSlots;
use crate::message::GuestRange;
use crate::sync::receive::Arrival;
use crate::sync::send::Commit;
use crate::sync::send::Outcome;
use crate::wake::WakeList;
use migration_transport_protocol::control::ChannelProtection;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameFlags;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use migration_transport_protocol::header::REQUEST_STATUS_LEN;
use smallvec::SmallVec;
use std::sync::Arc;
use zerocopy::FromZeros;

/// Smaller messages are only compressed on request. The way through a codec
/// thread takes longer than their transfer.
pub(crate) const MIN_COMPRESSED_MESSAGE: u32 = 4096;

/// The place of a message in the sequence of its channel, and what it needs.
pub(super) struct Admitted {
    pub commit: Commit,
    pub resources: Resources,
}

/// What a frame needs besides its content.
#[derive(Default)]
pub(super) struct Resources {
    /// The memory to compress it.
    pub slots: Option<OutputSlots>,
    /// The permit of the backend, if it limits the number of frames.
    pub permit: Option<SendPermit>,
}

/// A message in the form that the backend needs.
pub(super) struct Payload {
    buffers: SmallVec<[PoolBuffer; 2]>,
    pieces: SmallVec<[Piece; 4]>,
    /// The size of the content that belongs to the frame.
    len: u32,
    /// The size of the guest memory that the backend places directly.
    placed: u64,
}

impl Payload {
    pub fn places_memory(&self) -> bool {
        self.placed != 0
    }

    /// Returns whether the peer gets no message, only guest memory.
    pub fn is_placement(&self) -> bool {
        self.places_memory() && self.len == 0
    }
}

/// Returns whether frames of a channel can be compressed.
pub(super) fn allows_compression(config: &ChannelConfig) -> bool {
    config.class == TrafficClass::Bulk && config.protection == ChannelProtection::Default
}

impl ChannelShared {
    /// Checks that `range` is accessible guest memory.
    fn check_guest_range(&self, range: &GuestRange) -> Result<(), TransportError> {
        if self.config.guest_memory == GuestMemoryMode::None {
            return Err(TransportError::InvalidArgument(
                "the channel does not transfer guest memory",
            ));
        }
        let memory = self.core.config.guest_memory.as_ref();
        let memory = memory.ok_or(TransportError::InvalidArgument(
            "the instance has no guest memory",
        ))?;
        let is_valid = range.len != 0
            && range.gpa.checked_add(range.len - 1).is_some_and(|last| {
                memory.probe_gpa_readable(range.gpa).is_ok()
                    && memory.probe_gpa_readable(last).is_ok()
            });
        if is_valid {
            Ok(())
        } else {
            Err(TransportError::InvalidArgument(
                "range is not in the guest memory",
            ))
        }
    }

    /// Validates a message and copies its bytes into a buffer of `pool`.
    pub(super) async fn prepare(
        &self,
        message: Message<'_>,
        pool: Option<&BufferPool>,
    ) -> Result<Payload, TransportError> {
        let pool = pool.ok_or(TransportError::InvalidArgument(
            "the peer does not accept this message",
        ))?;
        let limit = u64::from(self.peer().receive.buffer_size);
        let is_direct = self.config.guest_memory == GuestMemoryMode::DirectPlacement;
        let (mut copied, mut total, mut placed) = (0u64, 0u64, 0u64);
        for segment in &message.segments {
            total = total.saturating_add(match segment {
                Segment::Copy(bytes) => {
                    copied += bytes.len() as u64;
                    bytes.len() as u64
                }
                Segment::Buffer(buffer) => {
                    if !pool.owns(&buffer.buffer) {
                        return Err(TransportError::InvalidArgument(
                            "send buffer belongs to a different channel",
                        ));
                    }
                    buffer.len() as u64
                }
                Segment::Guest(range) => {
                    self.check_guest_range(range)?;
                    if is_direct {
                        placed = placed.saturating_add(range.len);
                        0
                    } else {
                        range.len
                    }
                }
            });
        }
        let buffer_size = pool.buffer_size() as u64;
        for (size, limit) in [(total, limit), (copied, buffer_size)] {
            if size > limit {
                return Err(TransportError::MessageTooLarge { size, limit });
            }
        }

        let mut payload = Payload {
            buffers: SmallVec::new(),
            pieces: SmallVec::new(),
            len: total as u32,
            placed,
        };
        let mut position = 0;
        if copied != 0 {
            let buffer = pool.acquire().await.map_err(|_| self.send_error())?;
            payload.buffers.push(buffer);
        }
        for segment in message.segments {
            let piece = match segment {
                Segment::Copy(bytes) => {
                    let range = position..position + bytes.len();
                    if range.is_empty() {
                        continue;
                    }
                    payload.buffers[0][range.clone()].copy_from_slice(bytes);
                    position = range.end;
                    Piece::Buffer { buffer: 0, range }
                }
                Segment::Buffer(buffer) => {
                    let range = 0..buffer.len();
                    payload.buffers.push(buffer.buffer);
                    Piece::Buffer {
                        buffer: payload.buffers.len() - 1,
                        range,
                    }
                }
                Segment::Guest(range) => Piece::Guest(range),
            };
            payload.pieces.push(piece);
        }
        Ok(payload)
    }

    /// Returns whether to compress a message.
    fn compresses(&self, len: u32, option: CompressionOverride) -> bool {
        let option = match option {
            CompressionOverride::Default => self.config.send.compression,
            option => option,
        };
        allows_compression(&self.config)
            && match option {
                CompressionOverride::Default => len >= MIN_COMPRESSED_MESSAGE,
                CompressionOverride::Off => false,
                CompressionOverride::On => len != 0,
            }
    }

    /// Waits for the memory to compress a message. Returns `None` if it is not
    /// compressed.
    pub(super) async fn acquire_slots(
        &self,
        payload: &Payload,
        options: &SendOptions,
    ) -> Result<Option<OutputSlots>, TransportError> {
        let Some(codec) = self.core.codec.get() else {
            return Ok(None);
        };
        // The backend transfers placed guest memory itself.
        if payload.places_memory() || !self.compresses(payload.len, options.compression) {
            return Ok(None);
        }
        let slots = codec.acquire_output(self.io().memory(), payload.len).await;
        slots.map(Some).map_err(|error| match error {
            BackendError::ResourceExhausted => TransportError::ResourceExhausted("codec memory"),
            _ => self.send_error(),
        })
    }

    fn submit(
        self: &Arc<Self>,
        header: FrameHeader,
        payload: Payload,
        resources: Resources,
        token: CompletionToken,
    ) {
        let places_memory = payload.places_memory();
        let frame = OutboundFrame {
            header: FrameHeader {
                channel_id: self.id.0.into(),
                flags: header.flags().with_placed(places_memory).into_bits().into(),
                payload_len: payload.len.into(),
                content_len: payload.len.into(),
                ..header
            },
            extensions: ExtensionBytes::new(),
            buffers: payload.buffers,
            pieces: payload.pieces,
            class: self.frame_class(),
            placement: places_memory,
            permit: resources.permit,
            reservation: None,
            token,
            backend_data: 0,
        };
        let (Some(slots), Some(codec)) = (resources.slots, self.core.codec.get()) else {
            return self.submit_frame(frame);
        };
        let this = self.clone();
        let guest_memory = self.core.config.guest_memory.as_ref();
        codec.compress(frame, guest_memory, slots, move |result| match result {
            Ok(frame) => this.submit_frame(frame),
            Err(error) => this.core.fail(error.into()),
        });
    }

    fn submit_frame(&self, frame: OutboundFrame) {
        self.counters.wire_bytes_sent.add(frame.transfer_len());
        self.io().submit(frame);
    }

    /// Sends a message that has its place in the sequence of the channel.
    pub(super) fn send_message(
        self: &Arc<Self>,
        Admitted { commit, resources }: Admitted,
        is_request: bool,
        payload: Payload,
        options: &SendOptions,
    ) {
        self.count_sent(&payload);
        let flags = FrameFlags::new()
            .with_force_ack(options.force_ack)
            .with_credit_exhausted(commit.credit_exhausted);
        self.submit(
            FrameHeader {
                frame_type: if is_request {
                    FrameType::REQUEST
                } else {
                    FrameType::DATA
                },
                flags: flags.into_bits().into(),
                sequence: commit.sequence.into(),
                generation: commit.generation.into(),
                ..FrameHeader::new_zeroed()
            },
            payload,
            resources,
            CompletionToken::Message {
                channel: self.id,
                sequence: commit.sequence,
            },
        );
    }

    fn count_sent(&self, payload: &Payload) {
        self.counters.messages_sent.increment();
        self.counters
            .content_bytes_sent
            .add(u64::from(payload.len) + payload.placed);
    }

    /// Lets the backend place guest memory without a message.
    pub(super) fn send_placement(self: &Arc<Self>, id: u64, permit: SendPermit, payload: Payload) {
        self.count_sent(&payload);
        self.submit(
            // No frame is sent, so the header only names the channel.
            FrameHeader {
                frame_type: FrameType::DATA,
                ..FrameHeader::new_zeroed()
            },
            payload,
            Resources {
                permit: Some(permit),
                slots: None,
            },
            CompletionToken::Placement {
                channel: self.id,
                id,
            },
        );
    }

    /// Sends the terminal frame of a request, and counts it as processed.
    fn send_terminal(
        self: &Arc<Self>,
        frame_type: FrameType,
        request: u64,
        payload: Payload,
        slots: Option<OutputSlots>,
    ) {
        {
            let mut state = self.state.lock();
            if state.is_silent() {
                return;
            }
            state.tokens += 1;
        }
        self.submit(
            FrameHeader {
                frame_type,
                reply_to: request.into(),
                ..FrameHeader::new_zeroed()
            },
            payload,
            Resources {
                slots,
                permit: None,
            },
            CompletionToken::Terminal { channel: self.id },
        );
        // The channel must not retire before the frame is counted.
        self.state.lock().peer_requests -= 1;
        self.processed(request, true);
        self.check_retired();
    }

    pub(super) fn send_response(
        self: &Arc<Self>,
        request: u64,
        payload: Payload,
        slots: Option<OutputSlots>,
    ) {
        self.send_terminal(FrameType::RESPONSE, request, payload, slots);
    }

    pub(super) fn send_status(self: &Arc<Self>, request: u64, status: u32) {
        self.send_terminal(
            FrameType::REQUEST_STATUS,
            request,
            Payload {
                buffers: SmallVec::new(),
                pieces: [Piece::Status(status.to_le_bytes())].into_iter().collect(),
                len: REQUEST_STATUS_LEN,
                placed: 0,
            },
            None,
        );
    }

    fn count_received(&self, header: &FrameHeader) {
        let head = size_of::<FrameHeader>() as u64 + u64::from(header.ext_words) * 8;
        self.counters
            .wire_bytes_received
            .add(head + u64::from(header.payload_len.get()));
    }

    /// Checks the flags that depend on the configuration of the channel.
    fn check_flags(&self, header: &FrameHeader) -> Result<(), ChannelViolation> {
        let flags = header.flags();
        if flags.compressed() && !allows_compression(&self.config) {
            return Err(ChannelViolation::CompressionNotAllowed);
        }
        if flags.placed() && self.config.guest_memory != GuestMemoryMode::DirectPlacement {
            return Err(ChannelViolation::PlacementNotAllowed);
        }
        Ok(())
    }

    /// Processes a data, request or terminal frame.
    pub fn on_frame(
        self: &Arc<Self>,
        header: &FrameHeader,
        payload: InboundPayload,
    ) -> Result<(), ProtocolError> {
        match header.frame_type {
            FrameType::DATA | FrameType::REQUEST => self.on_message(header, payload),
            _ => self.on_terminal(header, payload),
        }
        .map_err(|violation| violation.on(self.id))
    }

    /// Returns the target for the payload of a data or request frame.
    pub fn message_target(&self, header: &FrameHeader) -> Result<InboundTarget, ChannelViolation> {
        let content_len = header.content_len.get();
        if content_len > self.config.receive.buffer_size {
            return Err(ChannelViolation::TooLong(content_len));
        }
        self.check_flags(header)?;
        let mut state = self.state.lock();
        state
            .receive
            .reserve(header.sequence.get(), header.generation.get())?;
        if state.receive.is_ended() {
            return Ok(InboundTarget::Discard);
        }
        // Each message inside the window has a buffer: the user returns it
        // before the watermark passes the message.
        let buffer = self.receive_pool.as_ref().and_then(BufferPool::try_acquire);
        Ok(InboundTarget::Buffer(
            buffer.expect("window matches the number of buffers"),
        ))
    }

    fn on_message(
        self: &Arc<Self>,
        header: &FrameHeader,
        payload: InboundPayload,
    ) -> Result<(), ChannelViolation> {
        self.counters.messages_received.increment();
        self.counters
            .content_bytes_received
            .add(header.content_len.get().into());
        self.count_received(header);
        let sequence = header.sequence.get();
        let is_request = header.frame_type == FrameType::REQUEST;
        let flags = header.flags();
        let discarded = {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            if state.failed {
                return Ok(());
            }
            state
                .receive
                .frame_received(sequence, flags.credit_exhausted());
            state.peer_requests += u64::from(is_request);
            match payload {
                InboundPayload::Buffer(buffer) => state
                    .receive
                    .deliver(
                        Arrival {
                            sequence,
                            generation: header.generation.get(),
                            is_request,
                            force_ack: flags.force_ack(),
                            credit_exhausted: flags.credit_exhausted(),
                            len: header.content_len.get() as usize,
                            buffer,
                        },
                        &mut wakes,
                    )
                    .is_some(),
                InboundPayload::Discarded if state.receive.is_ended() => true,
                // The instance is about to fail.
                InboundPayload::Discarded => return Ok(()),
                InboundPayload::Staged(_) => return Err(ChannelViolation::InvalidState),
            }
        };
        if discarded {
            if is_request {
                self.send_status(sequence, ABANDONED);
            } else {
                self.reject_data(sequence, ABANDONED);
            }
        }
        self.check_retired();
        Ok(())
    }

    /// Returns the target for the payload of a terminal frame.
    pub fn terminal_target(&self, header: &FrameHeader) -> Result<InboundTarget, ChannelViolation> {
        let content_len = header.content_len.get();
        if header.frame_type == FrameType::RESPONSE && content_len > self.config.receive.buffer_size
        {
            return Err(ChannelViolation::TooLong(content_len));
        }
        self.check_flags(header)?;
        let buffer = self
            .state
            .lock()
            .send
            .begin_terminal(header.reply_to.get())?;
        Ok(InboundTarget::Buffer(buffer))
    }

    fn on_terminal(
        self: &Arc<Self>,
        header: &FrameHeader,
        payload: InboundPayload,
    ) -> Result<(), ChannelViolation> {
        self.count_received(header);
        let InboundPayload::Buffer(buffer) = payload else {
            return Err(ChannelViolation::InvalidState);
        };
        let len = header.content_len.get() as usize;
        let outcome = if header.frame_type == FrameType::RESPONSE {
            Outcome::Response { buffer, len }
        } else {
            let (status, _) = buffer
                .split_first_chunk()
                .expect("response buffers have room for a status");
            let status = u32::from_le_bytes(*status);
            // The channel can only be released when all buffers are back.
            drop(buffer);
            Outcome::Status(status)
        };
        {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            state.received_terminals += 1;
            state
                .send
                .end_request(header.reply_to.get(), outcome, &mut wakes);
        }
        self.check_retired();
        Ok(())
    }
}

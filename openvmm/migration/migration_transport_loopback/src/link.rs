// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! One direction of a connection.

use crate::ControlRecord;
use crate::Mutation;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FRAME_HEADER_SIZE;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameKind;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::task::Poll;
use std::task::Waker;
use zerocopy::FromBytes;

/// The connection was closed or broken by the other side.
#[derive(Debug)]
pub(crate) struct Disconnected;

/// A frame with its data.
#[derive(Clone)]
pub(crate) struct WireFrame {
    header: [u8; FRAME_HEADER_SIZE],
    extensions: ExtensionBytes,
    payload: Vec<u8>,
    /// The placements that must be visible before the frame is delivered.
    required: u64,
}

impl WireFrame {
    pub fn new(
        header: [u8; FRAME_HEADER_SIZE],
        extensions: ExtensionBytes,
        payload: Vec<u8>,
        required: u64,
    ) -> Self {
        Self {
            header,
            extensions,
            payload,
            required,
        }
    }

    fn head_len(&self) -> u64 {
        (FRAME_HEADER_SIZE + self.extensions.as_bytes().len()) as u64
    }

    pub fn len(&self) -> u64 {
        self.head_len() + self.payload.len() as u64
    }
}

/// A byte pipe with a limited capacity that keeps whole frames.
///
/// The content of a frame is available from the start. The counters model how
/// much of it was written and read.
pub(crate) struct Link {
    capacity: u64,
    state: Mutex<LinkState>,
}

#[derive(Default)]
struct LinkState {
    frames: VecDeque<InFlight>,
    /// Bytes that were written and not read.
    backlog: u64,
    paused: bool,
    closed: bool,
    disconnected: bool,
    /// The number of bytes that the reader has taken.
    read: u64,
    mutations: Vec<(usize, Mutation)>,
    reader: Option<Waker>,
    writer: Option<Waker>,
    /// The control frames that were read, if they are recorded.
    control: Option<Vec<ControlRecord>>,
}

struct InFlight {
    frame: WireFrame,
    written: u64,
    read: u64,
}

impl LinkState {
    /// Applies the next mutation. Returns the number of copies that arrive.
    fn mutate_next(&mut self, frame: &mut WireFrame) -> usize {
        let mut copies = 1;
        self.mutations.retain_mut(|(skip, mutation)| {
            if *skip > 0 {
                *skip -= 1;
                return true;
            }
            match *mutation {
                Mutation::Drop => copies = 0,
                Mutation::Duplicate => copies = 2,
                Mutation::CorruptHeader { offset, xor } => frame.header[offset] ^= xor,
                Mutation::CorruptPayload { offset, xor } => frame.payload[offset] ^= xor,
            }
            false
        });
        copies
    }
}

fn wake(waker: Option<Waker>) {
    if let Some(waker) = waker {
        waker.wake();
    }
}

impl Link {
    pub fn new(capacity: u64) -> Self {
        Self {
            capacity,
            state: Mutex::default(),
        }
    }

    /// Writes a frame in steps of at most `chunk` bytes. Waits while the pipe
    /// is full.
    pub async fn send(&self, mut frame: WireFrame, chunk: u64) -> Result<(), Disconnected> {
        let len = frame.len();
        {
            let mut state = self.state.lock();
            let copies = state.mutate_next(&mut frame);
            if copies == 0 {
                return Ok(());
            }
            for _ in 1..copies {
                state.backlog += len;
                state.frames.push_back(InFlight {
                    frame: frame.clone(),
                    written: len,
                    read: 0,
                });
            }
            state.frames.push_back(InFlight {
                frame,
                written: 0,
                read: 0,
            });
        }
        poll_fn(|cx| {
            let mut state = self.state.lock();
            if state.disconnected {
                return Poll::Ready(Err(Disconnected));
            }
            let space = self.capacity.saturating_sub(state.backlog);
            // A frame can only be read completely after it was written.
            let current = state.frames.back_mut().expect("frame is being written");
            let written = (len - current.written).min(space).min(chunk);
            current.written += written;
            let done = current.written == len;
            state.backlog += written;
            let reader = if written != 0 {
                state.reader.take()
            } else {
                None
            };
            if !done {
                state.writer = Some(cx.waker().clone());
            }
            drop(state);
            wake(reader);
            if done {
                return Poll::Ready(Ok(()));
            }
            if written != 0 {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        })
        .await
    }

    /// Adds a frame without a limit.
    pub fn send_now(&self, frame: WireFrame) {
        let len = frame.len();
        let reader = {
            let mut state = self.state.lock();
            state.backlog += len;
            state.frames.push_back(InFlight {
                frame,
                written: len,
                read: 0,
            });
            state.reader.take()
        };
        wake(reader);
    }

    /// Reads until `target` bytes of the first frame are read. Returns `false`
    /// at the end of the stream.
    async fn read_to(&self, target: impl Fn(&WireFrame) -> u64) -> Result<bool, Disconnected> {
        poll_fn(|cx| {
            let mut state = self.state.lock();
            let state = &mut *state;
            if state.disconnected {
                return Poll::Ready(Err(Disconnected));
            }
            if !state.paused {
                let Some(current) = state.frames.front_mut() else {
                    if state.closed {
                        return Poll::Ready(Ok(false));
                    }
                    state.reader = Some(cx.waker().clone());
                    return Poll::Pending;
                };
                let target = target(&current.frame);
                let read = current.written.min(target) - current.read.min(target);
                current.read += read;
                state.backlog -= read;
                state.read += read;
                if read != 0 {
                    wake(state.writer.take());
                }
                if current.read >= target {
                    return Poll::Ready(Ok(true));
                }
            }
            state.reader = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// Reads the header and the extensions of the next frame, and the placements
    /// that it needs. Returns `None` at the end of the stream.
    pub async fn receive_head(
        &self,
    ) -> Result<Option<(FrameHeader, ExtensionBytes, u64)>, Disconnected> {
        if !self.read_to(WireFrame::head_len).await? {
            return Ok(None);
        }
        let state = self.state.lock();
        let frame = &state.frames.front().ok_or(Disconnected)?.frame;
        let header = FrameHeader::read_from_bytes(&frame.header).expect("header has a fixed size");
        Ok(Some((header, frame.extensions.clone(), frame.required)))
    }

    /// Reads the payload of the frame that [`Self::receive_head`] returned.
    pub async fn receive_payload(&self) -> Result<Vec<u8>, Disconnected> {
        self.read_to(WireFrame::len).await?;
        let mut state = self.state.lock();
        let state = &mut *state;
        let frame = state.frames.pop_front().ok_or(Disconnected)?.frame;
        if let Some(control) = &mut state.control {
            let header =
                FrameHeader::read_from_bytes(&frame.header).expect("header has a fixed size");
            if header.frame_type.kind() == Some(FrameKind::Control) {
                control.push(ControlRecord {
                    frame_type: header.frame_type,
                    end: state.read,
                });
            }
        }
        Ok(frame.payload)
    }

    /// Ends the stream after the frames that were sent.
    pub fn close(&self) {
        let reader = {
            let mut state = self.state.lock();
            state.closed = true;
            state.reader.take()
        };
        wake(reader);
    }

    /// Breaks the connection for both sides.
    pub fn disconnect(&self) {
        let wakers = {
            let mut state = self.state.lock();
            state.disconnected = true;
            [state.reader.take(), state.writer.take()]
        };
        wakers.into_iter().for_each(wake);
    }

    pub fn record_control_frames(&self) {
        self.state.lock().control.get_or_insert_default();
    }

    pub fn take_control_records(&self) -> Vec<ControlRecord> {
        let mut state = self.state.lock();
        state
            .control
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// Returns the number of bytes that the reader has taken.
    pub fn bytes_read(&self) -> u64 {
        self.state.lock().read
    }

    pub fn set_paused(&self, paused: bool) {
        let reader = {
            let mut state = self.state.lock();
            state.paused = paused;
            state.reader.take()
        };
        wake(reader);
    }

    pub fn mutate(&self, skip: usize, mutation: Mutation) {
        self.state.lock().mutations.push((skip, mutation));
    }
}

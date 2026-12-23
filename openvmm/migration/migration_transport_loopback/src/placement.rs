// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Models a backend with a device that writes to the memory of the peer.
//!
//! Such a backend has buffers that it registers once, knows which receive
//! buffers of the peer are free, and places guest memory without the peer.

use crate::PlacementProfile;
use guestmem::GuestMemory;
use migration_transport::ChannelId;
use migration_transport::GuestRange;
use migration_transport::PlacementOrdering;
use migration_transport::backend::BackendError;
use migration_transport::backend::InboundFrame;
use migration_transport::backend::SendPermit;
use migration_transport::buffer::BufferClass;
use migration_transport::buffer::BufferMemory;
use migration_transport::buffer::BufferPool;
use migration_transport::buffer::BufferUsage;
use migration_transport::buffer::HeapMemory;
use migration_transport::buffer::PoolBuffer;
use migration_transport::send_queue::SendUnit;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::task::Waker;

/// A number of permits per channel.
#[derive(Default)]
pub(crate) struct Permits(Mutex<HashMap<ChannelId, Arc<ChannelPermits>>>);

struct ChannelPermits {
    /// Only counts. Its buffers are empty.
    pool: BufferPool,
    taken: Mutex<Vec<PoolBuffer>>,
}

impl Permits {
    pub fn add_channel(&self, channel: ChannelId, count: u32) {
        let region = HeapMemory
            .allocate(BufferClass {
                buffer_size: 0,
                count,
                usage: BufferUsage::Control,
            })
            .expect("empty buffers need no memory");
        let permits = ChannelPermits {
            pool: BufferPool::new(region, 0),
            taken: Mutex::default(),
        };
        self.0.lock().insert(channel, Arc::new(permits));
    }

    pub fn remove_channel(&self, channel: ChannelId) {
        if let Some(permits) = self.0.lock().remove(&channel) {
            permits.pool.close();
        }
    }

    pub fn close(&self) {
        for permits in self.0.lock().values() {
            permits.pool.close();
        }
    }

    /// Waits for a permit. If it is not used, it is returned. Otherwise,
    /// [`Self::release`] returns it.
    pub async fn acquire(&self, channel: ChannelId) -> Result<SendPermit, BackendError> {
        let permits = self.0.lock().get(&channel).cloned();
        let permits = permits.ok_or(BackendError::Aborted)?;
        let permit = permits.pool.acquire().await;
        permits
            .taken
            .lock()
            .push(permit.map_err(|_| BackendError::Aborted)?);
        Ok(SendPermit::new(move || {
            let permit = permits.taken.lock().pop();
            drop(permit);
        }))
    }

    /// Returns a permit that was used.
    pub fn release(&self, channel: ChannelId) {
        let permits = self.0.lock().get(&channel).cloned();
        let permit = permits.and_then(|permits| permits.taken.lock().pop());
        drop(permit);
    }

    /// Returns the number of permits that are not in use.
    pub fn available(&self, channel: ChannelId) -> Option<usize> {
        let permits = self.0.lock();
        permits
            .get(&channel)
            .map(|permits| permits.pool.available())
    }
}

/// A part of a unit, i.e. a placement or the frames for the connection.
///
/// The unit is reported when all parts are done. If a part is dropped before,
/// the unit has failed.
#[derive(Clone)]
pub(crate) struct UnitPart(Option<Arc<Mutex<Option<SendUnit>>>>);

impl UnitPart {
    pub fn new(unit: SendUnit) -> Self {
        Self(Some(Arc::new(Mutex::new(Some(unit)))))
    }

    /// Reports success if this is the last part.
    pub fn done(mut self) {
        if let Some(unit) = self.0.take().and_then(Arc::into_inner)
            && let Some(unit) = unit.into_inner()
        {
            unit.complete();
        }
    }
}

impl Drop for UnitPart {
    fn drop(&mut self) {
        let unit = self.0.take().and_then(|unit| unit.lock().take());
        // Reports the failure without the lock.
        drop(unit);
    }
}

/// Guest memory on its way to the peer.
pub(crate) struct Placement {
    pub id: u64,
    pub content: Vec<(GuestRange, Vec<u8>)>,
    pub unit: UnitPart,
}

/// A frame that arrived before its placements.
pub(crate) struct HeldFrame {
    pub connection: u32,
    pub required: u64,
    pub frame: InboundFrame,
}

/// The placements in one direction.
pub(crate) struct PlacementLink {
    ordering: PlacementOrdering,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The number of placements that were submitted.
    last: u64,
    /// The placements that are not visible yet, with their channels.
    invisible: BTreeMap<u64, ChannelId>,
    queue: VecDeque<Placement>,
    /// Frames that wait for a placement.
    held: Vec<HeldFrame>,
    /// The number of tasks that write or drop placements.
    busy: u32,
    is_paused: bool,
    fail_next: bool,
    is_closed: bool,
    wakers: Vec<Waker>,
}

impl PlacementLink {
    pub fn new(profile: &PlacementProfile) -> Self {
        Self {
            ordering: profile.ordering,
            state: Mutex::default(),
        }
    }

    fn update<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        let (result, wakers) = {
            let mut state = self.state.lock();
            let result = f(&mut state);
            (result, std::mem::take(&mut state.wakers))
        };
        wakers.into_iter().for_each(Waker::wake);
        result
    }

    async fn wait<T>(&self, mut f: impl FnMut(&mut State) -> Option<T>) -> T {
        poll_fn(|cx| {
            let mut state = self.state.lock();
            if let Some(result) = f(&mut state) {
                return Poll::Ready(result);
            }
            state.wakers.push(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// Returns the value for [`HeldFrame::required`] of a frame. Must be
    /// called in the order in which the frames are submitted.
    pub fn register(&self, channel: ChannelId, places_memory: bool) -> u64 {
        let mut state = self.state.lock();
        if places_memory {
            state.last += 1;
            let id = state.last;
            state.invisible.insert(id, channel);
            return id;
        }
        match self.ordering {
            PlacementOrdering::OrderedWithFrames => state.last,
            PlacementOrdering::Unordered => 0,
        }
    }

    /// Records that a placement is visible, or that it will never be.
    pub fn finish(&self, id: u64) {
        self.update(|state| state.invisible.remove(&id));
    }

    pub fn send(&self, placement: Placement) {
        let dropped = self.update(|state| {
            if state.is_closed {
                return Some(placement);
            }
            state.queue.push_back(placement);
            None
        });
        drop(dropped);
    }

    fn is_deliverable(&self, state: &State, held: &HeldFrame) -> bool {
        let channel = ChannelId(held.frame.header.channel_id.get());
        match self.ordering {
            PlacementOrdering::OrderedWithFrames => state
                .invisible
                .range(..=held.required)
                .all(|(_, other)| *other != channel),
            PlacementOrdering::Unordered => !state.invisible.contains_key(&held.required),
        }
    }

    /// Returns a frame if its placements are visible. Otherwise, it is returned
    /// by [`Self::next_held`] later. The connection can continue in the
    /// meantime.
    pub fn deliver_or_hold(&self, frame: HeldFrame) -> Option<HeldFrame> {
        let mut state = self.state.lock();
        if self.is_deliverable(&state, &frame) {
            return Some(frame);
        }
        state.held.push(frame);
        None
    }

    /// Waits for a held frame that can be delivered. Returns `None` when the
    /// link is closed.
    pub async fn next_held(&self) -> Option<HeldFrame> {
        self.wait(|state| {
            if state.is_closed {
                return Some(None);
            }
            let index = state
                .held
                .iter()
                .position(|held| self.is_deliverable(state, held))?;
            Some(Some(state.held.remove(index)))
        })
        .await
    }

    /// Writes the placements to the memory of this node until the link is
    /// closed.
    pub async fn run(&self, memory: Option<&GuestMemory>) -> Result<(), BackendError> {
        loop {
            let next = self
                .wait(|state| {
                    if state.is_closed {
                        return Some(None);
                    }
                    if state.is_paused {
                        return None;
                    }
                    let placement = match self.ordering {
                        PlacementOrdering::OrderedWithFrames => state.queue.pop_front()?,
                        // The latest one first, to find users that expect an
                        // order.
                        PlacementOrdering::Unordered => state.queue.pop_back()?,
                    };
                    state.busy += 1;
                    Some(Some((placement, std::mem::take(&mut state.fail_next))))
                })
                .await;
            let Some((placement, fail)) = next else {
                return Ok(());
            };
            let result = if fail {
                Err(BackendError::Other("placement failed".into()))
            } else {
                write(memory, &placement.content)
            };
            if result.is_ok() {
                self.finish(placement.id);
                placement.unit.done();
            } else {
                drop(placement);
            }
            self.update(|state| state.busy -= 1);
            result?;
        }
    }

    pub fn set_paused(&self, is_paused: bool) {
        self.update(|state| state.is_paused = is_paused);
    }

    pub fn fail_next(&self) {
        self.update(|state| state.fail_next = true);
    }

    /// Drops all placements. No unit is reported after this returns.
    pub async fn close(&self) {
        let dropped = self.update(|state| {
            state.is_closed = true;
            state.busy += 1;
            (
                std::mem::take(&mut state.queue),
                std::mem::take(&mut state.held),
            )
        });
        drop(dropped);
        self.update(|state| state.busy -= 1);
        self.wait(|state| (state.busy == 0).then_some(())).await;
    }
}

fn write(
    memory: Option<&GuestMemory>,
    content: &[(GuestRange, Vec<u8>)],
) -> Result<(), BackendError> {
    let memory = memory.ok_or(BackendError::Unsupported("guest memory"))?;
    for (range, bytes) in content {
        memory.write_at(range.gpa, bytes)?;
    }
    Ok(())
}

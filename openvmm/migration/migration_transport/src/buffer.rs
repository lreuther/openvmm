// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Buffer memory and buffer pools.
//!
//! All buffers that a backend transfers come from its [`BufferMemory`], so that
//! a backend can prepare them, e.g. register them with a device. Pools have a
//! fixed size. An empty pool makes its users wait; it never allocates.

use crate::backend::BackendError;
use crate::wake::WakeList;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::any::Any;
use std::collections::VecDeque;
use std::fmt;
use std::fmt::Debug;
use std::future::Future;
use std::ops::Deref;
use std::ops::DerefMut;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use thiserror::Error;
use zerocopy::FromBytes;
use zerocopy::FromZeros;
use zerocopy::Immutable;
use zerocopy::IntoBytes;
use zerocopy::KnownLayout;

const PAGE_SIZE: usize = 4096;

#[repr(C, align(4096))]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct Page([u8; PAGE_SIZE]);

/// Page-aligned memory for one buffer. Its address does not change.
pub struct AlignedBuffer(Box<[Page]>);

impl AlignedBuffer {
    /// Allocates zeroed memory of `size` bytes, rounded up to a page.
    pub fn new(size: usize) -> Result<Self, BackendError> {
        <[Page]>::new_box_zeroed_with_elems(size.div_ceil(PAGE_SIZE))
            .map(Self)
            .map_err(|_| BackendError::ResourceExhausted)
    }

    fn empty() -> Self {
        Self(Box::default())
    }

    /// Returns the memory.
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    /// Returns the memory for writing.
    pub fn as_mut_bytes(&mut self) -> &mut [u8] {
        self.0.as_mut_bytes()
    }
}

/// What the buffers of a pool are used for.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum BufferUsage {
    /// Messages to send.
    Send,
    /// Received messages.
    Receive,
    /// Received responses.
    Response,
    /// Responses to send.
    Terminal,
    /// Control frames, in both directions.
    Control,
    /// Compressed blocks to send.
    CodecOutput,
    /// Received compressed blocks.
    CodecStaging,
}

/// The size, number and usage of the buffers of a pool.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct BufferClass {
    /// The size of each buffer, in bytes.
    pub buffer_size: u32,
    /// The number of buffers.
    pub count: u32,
    /// What the buffers are used for.
    pub usage: BufferUsage,
}

impl BufferClass {
    /// Returns the size of all buffers, in bytes.
    pub fn total_bytes(&self) -> u64 {
        // A buffer occupies whole pages.
        u64::from(self.buffer_size).next_multiple_of(PAGE_SIZE as u64) * u64::from(self.count)
    }
}

/// Provides the memory for buffer pools.
pub trait BufferMemory: Send + Sync {
    /// Allocates the buffers of a pool.
    ///
    /// A backend with fixed memory takes them from the memory that it reserved
    /// at setup.
    fn allocate(&self, class: BufferClass) -> Result<BufferRegion, BackendError>;
}

/// Buffer memory from the heap.
#[derive(Debug, Default)]
pub struct HeapMemory;

impl BufferMemory for HeapMemory {
    fn allocate(&self, class: BufferClass) -> Result<BufferRegion, BackendError> {
        let buffers = (0..class.count)
            .map(|_| AlignedBuffer::new(class.buffer_size as usize))
            .collect::<Result<_, _>>()?;
        Ok(BufferRegion {
            buffers,
            owner: None,
        })
    }
}

/// Learns what happens to the buffers of a [`BufferRegion`].
pub trait RegionOwner: Any + Send + Sync {
    /// The buffer with the index `index` was returned to its pool.
    ///
    /// Called once each time, until the core disables the hook during teardown.
    fn buffer_released(&self, index: u32) {
        let _ = index;
    }

    /// The pool and all leases are gone. Returns the buffers with their indexes
    /// to the owner.
    fn reclaim(&self, buffers: Vec<(u32, AlignedBuffer)>) {
        drop(buffers);
    }
}

/// The memory of one pool.
pub struct BufferRegion {
    /// The buffers.
    pub buffers: Vec<AlignedBuffer>,
    /// The owner of the memory, or `None` if it is freed with the pool.
    pub owner: Option<Arc<dyn RegionOwner>>,
}

/// The pool was closed while a task waited for a buffer.
#[derive(Debug, Error)]
#[error("buffer pool is closed")]
pub struct PoolClosed;

/// A pool with a fixed number of buffers.
#[derive(Clone)]
pub struct BufferPool {
    shared: Arc<PoolShared>,
}

struct PoolShared {
    buffer_size: usize,
    count: usize,
    owner: Option<Arc<dyn RegionOwner>>,
    release_hook: AtomicBool,
    state: Mutex<PoolState>,
}

struct Slot {
    index: u32,
    memory: AlignedBuffer,
}

type Slots = SmallVec<[Slot; 1]>;

#[derive(Default)]
struct PoolState {
    // The last buffer returned is used first, because it is most likely in the
    // cache.
    free: Vec<Slot>,
    waiters: VecDeque<Waiter>,
    granted: Vec<(u64, Slots)>,
    next_waiter: u64,
    closed: bool,
}

struct Waiter {
    id: u64,
    count: usize,
    waker: Waker,
}

impl PoolState {
    fn take(&mut self, count: usize) -> Slots {
        self.free.drain(self.free.len() - count..).collect()
    }

    /// Serves waiters in FIFO order. A waiter gets all its buffers at once, so
    /// it never holds some of them while it waits for the others.
    fn grant(&mut self, wakes: &mut WakeList) {
        while let Some(waiter) = self
            .waiters
            .pop_front_if(|waiter| waiter.count <= self.free.len())
        {
            let slots = self.take(waiter.count);
            self.granted.push((waiter.id, slots));
            wakes.push(waiter.waker);
        }
    }
}

impl BufferPool {
    /// Creates a pool. `buffer_size` must not exceed the size of the buffers in
    /// `region`.
    pub fn new(region: BufferRegion, buffer_size: u32) -> Self {
        let buffer_size = buffer_size as usize;
        let free: Vec<_> = (0..)
            .zip(region.buffers)
            .map(|(index, memory)| {
                assert!(memory.as_bytes().len() >= buffer_size);
                Slot { index, memory }
            })
            .collect();
        Self {
            shared: Arc::new(PoolShared {
                buffer_size,
                count: free.len(),
                owner: region.owner,
                release_hook: AtomicBool::new(true),
                state: Mutex::new(PoolState {
                    free,
                    ..Default::default()
                }),
            }),
        }
    }

    /// Allocates memory for a pool and creates it.
    pub fn allocate(memory: &dyn BufferMemory, class: BufferClass) -> Result<Self, BackendError> {
        Ok(Self::new(memory.allocate(class)?, class.buffer_size))
    }

    /// Returns the size of each buffer, in bytes.
    pub fn buffer_size(&self) -> usize {
        self.shared.buffer_size
    }

    /// Returns the number of buffers.
    pub fn count(&self) -> usize {
        self.shared.count
    }

    /// Returns the number of buffers that are not in use.
    pub fn available(&self) -> usize {
        self.shared.state.lock().free.len()
    }

    /// Takes a buffer if one is free and no task waits for one.
    pub fn try_acquire(&self) -> Option<PoolBuffer> {
        let mut state = self.shared.state.lock();
        if state.closed || !state.waiters.is_empty() {
            return None;
        }
        let slot = state.free.pop()?;
        Some(self.lease(slot))
    }

    /// Waits for a buffer. Waiting tasks are served in FIFO order.
    pub async fn acquire(&self) -> Result<PoolBuffer, PoolClosed> {
        let mut buffers = self.acquire_many(1).await?;
        Ok(buffers.pop().expect("one buffer was requested"))
    }

    /// Waits until `count` buffers are free, and takes all of them at once.
    ///
    /// `count` must not exceed the size of the pool.
    pub fn acquire_many(&self, count: usize) -> Acquire<'_> {
        assert!(count <= self.shared.count);
        Acquire {
            pool: self,
            count,
            waiter: None,
        }
    }

    /// Fails all current and later requests for buffers.
    pub fn close(&self) {
        let mut wakes = WakeList::new();
        let mut state = self.shared.state.lock();
        state.closed = true;
        wakes.extend(state.waiters.drain(..).map(|waiter| waiter.waker));
    }

    /// Stops calls of [`RegionOwner::buffer_released`].
    pub fn disable_release_hook(&self) {
        self.shared.release_hook.store(false, Ordering::Release);
    }

    /// Returns whether `buffer` belongs to this pool.
    pub fn owns(&self, buffer: &PoolBuffer) -> bool {
        Arc::ptr_eq(&self.shared, &buffer.pool)
    }

    fn lease(&self, slot: Slot) -> PoolBuffer {
        PoolBuffer {
            index: slot.index,
            memory: slot.memory,
            pool: self.shared.clone(),
        }
    }
}

impl Debug for BufferPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferPool")
            .field("buffer_size", &self.buffer_size())
            .field("count", &self.count())
            .finish_non_exhaustive()
    }
}

impl Drop for PoolShared {
    fn drop(&mut self) {
        // Leases keep the pool alive, so all buffers are here.
        if let Some(owner) = &self.owner {
            let slots = std::mem::take(&mut self.state.get_mut().free);
            let buffers = slots.into_iter().map(|slot| (slot.index, slot.memory));
            owner.reclaim(buffers.collect());
        }
    }
}

/// Future of [`BufferPool::acquire_many`].
///
/// Dropping it returns the buffers that it was granted.
pub struct Acquire<'a> {
    pool: &'a BufferPool,
    count: usize,
    waiter: Option<u64>,
}

impl Future for Acquire<'_> {
    type Output = Result<SmallVec<[PoolBuffer; 1]>, PoolClosed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut state = this.pool.shared.state.lock();
        let slots = if let Some(id) = this.waiter {
            if let Some(i) = state.granted.iter().position(|(granted, _)| *granted == id) {
                this.waiter = None;
                state.granted.swap_remove(i).1
            } else if let Some(waiter) = state.waiters.iter_mut().find(|waiter| waiter.id == id) {
                waiter.waker.clone_from(cx.waker());
                return Poll::Pending;
            } else {
                this.waiter = None;
                return Poll::Ready(Err(PoolClosed));
            }
        } else if state.closed {
            return Poll::Ready(Err(PoolClosed));
        } else if state.waiters.is_empty() && this.count <= state.free.len() {
            state.take(this.count)
        } else {
            let id = state.next_waiter;
            state.next_waiter += 1;
            state.waiters.push_back(Waiter {
                id,
                count: this.count,
                waker: cx.waker().clone(),
            });
            this.waiter = Some(id);
            return Poll::Pending;
        };
        drop(state);
        Poll::Ready(Ok(slots
            .into_iter()
            .map(|slot| this.pool.lease(slot))
            .collect()))
    }
}

impl Drop for Acquire<'_> {
    fn drop(&mut self) {
        let Some(id) = self.waiter else { return };
        let mut wakes = WakeList::new();
        let mut state = self.pool.shared.state.lock();
        if let Some(i) = state.granted.iter().position(|(granted, _)| *granted == id) {
            let (_, slots) = state.granted.swap_remove(i);
            state.free.extend(slots);
        } else {
            state.waiters.retain(|waiter| waiter.id != id);
        }
        // A waiter behind this one can need fewer buffers.
        state.grant(&mut wakes);
    }
}

/// A leased buffer. Dropping it returns it to its pool.
pub struct PoolBuffer {
    index: u32,
    memory: AlignedBuffer,
    pool: Arc<PoolShared>,
}

impl PoolBuffer {
    /// Returns the index of the buffer in its region.
    pub fn index(&self) -> u32 {
        self.index
    }
}

impl Deref for PoolBuffer {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.memory.as_bytes()[..self.pool.buffer_size]
    }
}

impl DerefMut for PoolBuffer {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.memory.as_mut_bytes()[..self.pool.buffer_size]
    }
}

impl Debug for PoolBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolBuffer")
            .field("index", &self.index)
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

impl Drop for PoolBuffer {
    fn drop(&mut self) {
        {
            let mut wakes = WakeList::new();
            let mut state = self.pool.state.lock();
            state.free.push(Slot {
                index: self.index,
                memory: std::mem::replace(&mut self.memory, AlignedBuffer::empty()),
            });
            state.grant(&mut wakes);
        }
        if let Some(owner) = &self.pool.owner
            && self.pool.release_hook.load(Ordering::Acquire)
        {
            owner.buffer_released(self.index);
        }
    }
}

/// Buffer memory that a backend allocates once at setup.
///
/// A backend that must register memory with a device before it can use it
/// creates this in [`Backend::start`](crate::backend::Backend::start), from
/// [`BackendContext::buffer_reservations`](crate::backend::BackendContext::buffer_reservations).
/// Pools then only borrow their buffers, and return them when they are gone.
#[derive(Clone)]
pub struct FixedMemory(Arc<Mutex<Vec<Reservation>>>);

struct Reservation {
    class: BufferClass,
    /// The buffers that no pool uses, with their index in the reservation.
    free: Vec<(u32, AlignedBuffer)>,
}

impl FixedMemory {
    /// Allocates the memory for `reservations`.
    pub fn new(reservations: &[BufferClass]) -> Result<Self, BackendError> {
        let reserve = |&class: &BufferClass| {
            let buffers = (0..class.count)
                .map(|index| Ok((index, AlignedBuffer::new(class.buffer_size as usize)?)))
                .collect::<Result<_, BackendError>>()?;
            Ok(Reservation {
                class,
                free: buffers,
            })
        };
        let reservations = reservations.iter().map(reserve);
        Ok(Self(Arc::new(Mutex::new(
            reservations.collect::<Result<_, BackendError>>()?,
        ))))
    }

    /// Calls `f` with all buffers that no pool uses, for example to register
    /// them.
    pub fn for_each_free(&self, mut f: impl FnMut(&BufferClass, u32, &AlignedBuffer)) {
        for reservation in &*self.0.lock() {
            for (index, buffer) in &reservation.free {
                f(&reservation.class, *index, buffer);
            }
        }
    }
}

impl BufferMemory for FixedMemory {
    /// Takes buffers from the reservation with the same usage whose buffers fit
    /// best.
    fn allocate(&self, class: BufferClass) -> Result<BufferRegion, BackendError> {
        let count = class.count as usize;
        let mut reservations = self.0.lock();
        let (index, reservation) = reservations
            .iter_mut()
            .enumerate()
            .filter(|(_, reservation)| {
                reservation.class.usage == class.usage
                    && reservation.class.buffer_size >= class.buffer_size
                    && reservation.free.len() >= count
            })
            .min_by_key(|(_, reservation)| reservation.class.buffer_size)
            .ok_or(BackendError::ResourceExhausted)?;
        let first = reservation.free.len() - count;
        let (indexes, buffers) = reservation.free.drain(first..).unzip();
        Ok(BufferRegion {
            buffers,
            owner: Some(Arc::new(FixedRegion {
                memory: self.clone(),
                reservation: index,
                indexes,
                on_release: Mutex::new(None),
            })),
        })
    }
}

impl Debug for FixedMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reservations = self.0.lock();
        let free = reservations.iter().map(|r| (r.class, r.free.len()));
        f.debug_list().entries(free).finish()
    }
}

/// The part of a [`FixedMemory`] that a pool uses.
pub struct FixedRegion {
    memory: FixedMemory,
    reservation: usize,
    indexes: Vec<u32>,
    on_release: Mutex<Option<Arc<dyn Fn(u32) + Send + Sync>>>,
}

impl FixedRegion {
    /// Returns the region of a pool, or `None` if its memory is not fixed.
    pub fn of(pool: &BufferPool) -> Option<Arc<Self>> {
        let owner: Arc<dyn Any + Send + Sync> = pool.shared.owner.clone()?;
        owner.downcast().ok()
    }

    /// Returns the index of each buffer of the pool in its reservation.
    pub fn indexes(&self) -> &[u32] {
        &self.indexes
    }

    /// Calls `f` with the index of a buffer in its pool each time when the
    /// buffer is returned. Replaces the previous function.
    pub fn on_release(&self, f: impl Fn(u32) + Send + Sync + 'static) {
        *self.on_release.lock() = Some(Arc::new(f));
    }
}

impl RegionOwner for FixedRegion {
    fn buffer_released(&self, index: u32) {
        let on_release = self.on_release.lock().clone();
        if let Some(on_release) = on_release {
            on_release(index);
        }
    }

    fn reclaim(&self, buffers: Vec<(u32, AlignedBuffer)>) {
        let buffers = buffers
            .into_iter()
            .map(|(index, buffer)| (self.indexes[index as usize], buffer));
        let mut reservations = self.memory.0.lock();
        reservations[self.reservation].free.extend(buffers);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use test_with_tracing::test;

    fn class(count: u32) -> BufferClass {
        BufferClass {
            buffer_size: 100,
            count,
            usage: BufferUsage::Send,
        }
    }

    fn pool(count: u32) -> BufferPool {
        BufferPool::allocate(&HeapMemory, class(count)).unwrap()
    }

    #[test]
    fn buffers_have_the_requested_size_and_alignment() {
        let pool = pool(2);
        let mut buffer = pool.try_acquire().unwrap();
        assert_eq!(buffer.len(), 100);
        assert_eq!(buffer.as_ptr() as usize % PAGE_SIZE, 0);
        buffer.fill(1);
        assert!(pool.owns(&buffer));
        assert!(!tests::pool(1).owns(&buffer));
        assert_eq!(class(3).total_bytes(), 3 * 4096);
    }

    #[test]
    fn waiters_are_served_in_order_and_all_at_once() {
        let pool = pool(3);
        let mut held: Vec<_> = (0..3).map(|_| pool.try_acquire().unwrap()).collect();

        let mut large = pool.acquire_many(2);
        let mut small = pool.acquire_many(1);
        assert!((&mut large).now_or_never().is_none());
        assert!((&mut small).now_or_never().is_none());

        // The small request waits behind the large one, although one buffer is
        // free. A new request does not overtake them.
        held.pop();
        assert!((&mut large).now_or_never().is_none());
        assert!((&mut small).now_or_never().is_none());
        assert!(pool.try_acquire().is_none());

        held.pop();
        let large = large.now_or_never().unwrap().unwrap();
        assert_eq!(large.len(), 2);
        assert!((&mut small).now_or_never().is_none());
        drop(large);
        assert_eq!(small.now_or_never().unwrap().unwrap().len(), 1);
        assert_eq!(pool.available(), 2);
    }

    #[test]
    fn cancelled_waiters_lose_nothing() {
        let pool = pool(2);
        let held = pool.acquire_many(2).now_or_never().unwrap().unwrap();

        // Cancel after the grant: the buffers go to the next waiter.
        let mut first = pool.acquire_many(2);
        let mut second = pool.acquire_many(2);
        assert!((&mut first).now_or_never().is_none());
        assert!((&mut second).now_or_never().is_none());
        drop(held);
        assert_eq!(pool.available(), 0);
        drop(first);
        let held = second.now_or_never().unwrap().unwrap();

        // Cancel before the grant: a smaller request behind it can proceed.
        let mut large = pool.acquire_many(2);
        let mut small = pool.acquire_many(1);
        assert!((&mut large).now_or_never().is_none());
        assert!((&mut small).now_or_never().is_none());
        let mut held = held.into_iter();
        drop(held.next());
        assert!((&mut small).now_or_never().is_none());
        drop(large);
        assert!(small.now_or_never().unwrap().is_ok());
        drop(held);
        assert_eq!(pool.available(), 2);
    }

    #[test]
    fn close_fails_waiters_but_not_leases() {
        let pool = pool(1);
        let held = pool.try_acquire().unwrap();
        let mut waiting = pool.acquire_many(1);
        assert!((&mut waiting).now_or_never().is_none());
        pool.close();
        assert!(waiting.now_or_never().unwrap().is_err());
        assert_eq!(held.len(), 100);
        drop(held);
        assert!(pool.acquire().now_or_never().unwrap().is_err());
        assert!(pool.try_acquire().is_none());
    }

    #[test]
    fn owner_learns_of_releases_and_gets_its_memory_back() {
        #[derive(Default)]
        struct Owner {
            released: Mutex<Vec<u32>>,
            reclaimed: Mutex<usize>,
        }
        impl RegionOwner for Owner {
            fn buffer_released(&self, index: u32) {
                self.released.lock().push(index);
            }
            fn reclaim(&self, buffers: Vec<(u32, AlignedBuffer)>) {
                *self.reclaimed.lock() += buffers.len();
            }
        }

        let owner = Arc::new(Owner::default());
        let mut region = HeapMemory.allocate(class(2)).unwrap();
        region.owner = Some(owner.clone());
        let pool = BufferPool::new(region, 100);

        let a = pool.try_acquire().unwrap();
        let b = pool.try_acquire().unwrap();
        let index = a.index();
        assert_ne!(index, b.index());
        drop(a);
        assert_eq!(*owner.released.lock(), [index]);

        pool.disable_release_hook();
        drop(pool);
        // A lease keeps the memory valid after the pool is gone.
        assert_eq!(b.len(), 100);
        assert_eq!(*owner.reclaimed.lock(), 0);
        drop(b);
        assert_eq!(*owner.released.lock(), [index]);
        assert_eq!(*owner.reclaimed.lock(), 2);
    }

    #[test]
    fn fixed_memory_is_used_again() {
        let class = |buffer_size, count, usage| BufferClass {
            buffer_size,
            count,
            usage,
        };
        let memory = FixedMemory::new(&[
            class(8192, 4, BufferUsage::Send),
            class(4096, 3, BufferUsage::Send),
            class(4096, 1, BufferUsage::Receive),
        ])
        .unwrap();
        let allocate = |buffer_size, count| {
            BufferPool::allocate(&memory, class(buffer_size, count, BufferUsage::Send))
        };
        // The smallest buffers that are large enough.
        let small = allocate(100, 2).unwrap();
        assert_eq!(small.buffer_size(), 100);
        let large = allocate(4000, 2).unwrap();
        assert!(matches!(
            allocate(1, 3),
            Err(BackendError::ResourceExhausted)
        ));
        assert!(allocate(8193, 1).is_err());

        // The owner learns of each release.
        let released = Arc::new(Mutex::new(Vec::new()));
        let region = FixedRegion::of(&small).unwrap();
        assert_eq!(region.indexes(), [1, 2]);
        region.on_release({
            let released = released.clone();
            move |index| released.lock().push(index)
        });
        drop(region);
        let lease = small.try_acquire().unwrap();
        let index = lease.index();
        drop(lease);
        assert_eq!(*released.lock(), [index]);

        // A lease holds the memory of its pool.
        let lease = small.try_acquire().unwrap();
        drop((small, large));
        assert!(allocate(1, 4).is_ok());
        assert!(allocate(4096, 3).is_ok());
        let mut free = Vec::new();
        memory.for_each_free(|class, index, _| free.push((class.buffer_size, index)));
        assert_eq!(free.len(), 6);
        drop(lease);
        let small = allocate(4096, 3).unwrap();
        let mut indexes = FixedRegion::of(&small).unwrap().indexes().to_vec();
        indexes.sort_unstable();
        assert_eq!(indexes, [0, 1, 2]);
        assert!(FixedRegion::of(&pool(1)).is_none());
    }
}

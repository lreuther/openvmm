// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Generations, and dependencies between channels.

use super::ChannelSender;
use super::ChannelShared;
use crate::ChannelId;
use crate::TransportError;
use crate::core::Core;
use crate::sync::send::GenerationProgress;
use crate::sync::send::GenerationRequest;
use crate::sync::send::Target;
use crate::wake::WakeList;
use inspect::Inspect;
use std::collections::HashSet;
use std::fmt;
use std::fmt::Debug;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use thiserror::Error;
use tracing::Instrument;

/// An error while the dependencies of a channel change.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum DependencyError {
    /// The channel does not exist or is closed.
    #[error("channel {0} is not open")]
    UnknownChannel(ChannelId),
    /// A channel would depend on itself, directly or through other channels.
    #[error("dependencies form a cycle")]
    Cycle,
    /// A generation of the channel is about to start.
    #[error("a generation barrier is pending on the channel")]
    BarrierPending,
}

/// Replaces the dependencies of a channel.
pub(crate) fn set_dependencies(
    core: &Core,
    channel: ChannelId,
    on: &[ChannelId],
) -> Result<(), DependencyError> {
    let previous = {
        // Only this function adds dependencies, so the lock of the table keeps
        // the graph constant during the search.
        let table = core.table.lock();
        let get = |id| {
            table
                .get(id)
                .map_err(|_| DependencyError::UnknownChannel(id))
        };
        let channel = get(channel)?;
        let dependencies = on
            .iter()
            .map(|&id| get(id))
            .collect::<Result<Vec<_>, _>>()?;

        let mut visited = HashSet::new();
        let mut remaining = dependencies.clone();
        while let Some(next) = remaining.pop() {
            if next.id == channel.id {
                return Err(DependencyError::Cycle);
            }
            if visited.insert(next.id) {
                remaining.extend(next.state.lock().dependencies.iter().cloned());
            }
        }

        let mut state = channel.state.lock();
        if state.send.has_barrier() {
            return Err(DependencyError::BarrierPending);
        }
        std::mem::replace(&mut state.dependencies, dependencies)
    };
    drop(previous);
    Ok(())
}

impl ChannelSender {
    /// Starts a generation.
    ///
    /// Completes when each channel that this one
    /// [depends on](crate::TransportInstance::set_generation_dependencies) has
    /// ended the previous generation, and the peer has processed all their
    /// messages up to this generation. A dependency that was closed gracefully
    /// has ended all generations. The call does not wait for earlier messages of
    /// this channel.
    ///
    /// The previous generation of this channel ends immediately. Messages that
    /// are sent after the call belong to the new generation, and wait until it
    /// starts.
    ///
    /// If the future is dropped, the generation does not start, and the messages
    /// that wait for it fail with [`TransportError::Cancelled`]. The channel
    /// then accepts messages again after another call.
    ///
    /// The caller must not be responsible for ending the generation of a
    /// dependency, because it waits here for that.
    pub async fn begin_generation(&self, generation: u64) -> Result<(), TransportError> {
        let channel = self.channel();
        let mut barrier = {
            let mut wakes = WakeList::new();
            let mut state = channel.state.lock();
            state.send.start_barrier(generation, &mut wakes)?;
            BarrierWait {
                channel,
                previous: generation - 1,
                dependencies: state
                    .dependencies
                    .iter()
                    .map(|dependency| (dependency.clone(), None))
                    .collect(),
                is_open: false,
            }
        };
        // The locks of two channels are never held at the same time.
        for (dependency, _) in &barrier.dependencies {
            let mut wakes = WakeList::new();
            let request = GenerationRequest {
                end_through: generation - 1,
                requested_by: channel.id,
            };
            let mut state = dependency.state.lock();
            state.send.request_generation_end(request, &mut wakes);
        }
        let span = tracing::debug_span!(parent: &channel.span, "generation_barrier", generation);
        poll_fn(|cx| barrier.poll(cx)).instrument(span).await
    }

    /// Ends a generation, and all generations before it.
    ///
    /// Messages that are sent after the call wait until the next generation
    /// starts. Does nothing if the generation is ended already.
    pub fn end_generation(&self, generation: u64) -> Result<(), TransportError> {
        let mut wakes = WakeList::new();
        let mut state = self.channel().state.lock();
        if let Some(error) = state.send.closed() {
            return Err(error.clone());
        }
        state.send.end_generation(generation, &mut wakes);
        Ok(())
    }

    /// Returns a receiver for requests to end generations of this channel.
    ///
    /// Other channels that depend on this one cause them when they start a
    /// generation.
    pub fn generation_requests(&self) -> GenerationRequests {
        GenerationRequests {
            channel: self.channel().clone(),
            last: None,
        }
    }
}

/// A generation that is about to start, for `Inspect`.
#[derive(Inspect)]
pub(super) struct PendingGeneration {
    generation: u64,
    /// The dependencies that hold it back.
    #[inspect(with = "|x| inspect::iter_by_key(x.iter().map(|(id, reason)| (id, reason)))")]
    waits_for: Vec<(ChannelId, Blocker)>,
}

#[derive(Inspect)]
struct Blocker {
    key: String,
    /// The generation that the channel must complete.
    generation: u64,
    #[inspect(flatten)]
    progress: GenerationProgress,
}

impl ChannelShared {
    pub(super) fn pending_generation(&self) -> Option<PendingGeneration> {
        let (generation, dependencies) = {
            let state = self.state.lock();
            (state.send.pending_generation()?, state.dependencies.clone())
        };
        // The locks of two channels are never held at the same time.
        let waits_for = dependencies.iter().filter_map(|dependency| {
            let previous = generation - 1;
            let progress = dependency.state.lock().send.generation_progress(previous);
            (progress != GenerationProgress::Complete).then(|| {
                let blocker = Blocker {
                    key: dependency.key.to_string(),
                    generation: previous,
                    progress,
                };
                (dependency.id, blocker)
            })
        });
        Some(PendingGeneration {
            generation,
            waits_for: waits_for.collect(),
        })
    }
}

/// A pending start of a generation.
struct BarrierWait<'a> {
    channel: &'a Arc<ChannelShared>,
    /// The generation that the dependencies must complete.
    previous: u64,
    /// The dependencies, and the state of the wait for each of them.
    dependencies: Vec<(Arc<ChannelShared>, Option<u64>)>,
    is_open: bool,
}

impl BarrierWait<'_> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), TransportError>> {
        self.channel.state.lock().send.check_barrier(cx.waker())?;
        let mut is_ready = true;
        for (dependency, waiter) in &mut self.dependencies {
            let target = Target::Generation(self.previous);
            let mut state = dependency.state.lock();
            is_ready &= state
                .send
                .poll_reached(target, waiter, cx.waker())?
                .is_ready();
        }
        if !is_ready {
            return Poll::Pending;
        }
        let mut wakes = WakeList::new();
        let mut state = self.channel.state.lock();
        // The channel can fail while the dependencies are checked.
        if let Some(error) = state.send.closed() {
            return Poll::Ready(Err(error.clone()));
        }
        state.send.open_generation(&mut wakes);
        self.is_open = true;
        Poll::Ready(Ok(()))
    }
}

impl Drop for BarrierWait<'_> {
    fn drop(&mut self) {
        let mut finished = Vec::new();
        for (dependency, waiter) in &mut self.dependencies {
            let mut state = dependency.state.lock();
            if let Some(waiter) = waiter.take() {
                state.send.cancel_reached(waiter);
            }
            if state.send.is_finished() {
                finished.push(dependency.id);
            }
        }
        let _removed: Vec<_>;
        let mut wakes = WakeList::new();
        let mut state = self.channel.state.lock();
        if !self.is_open {
            state.send.withdraw_barrier(&mut wakes);
        }
        // They never delay a barrier again, so do not keep them alive.
        _removed = state
            .dependencies
            .extract_if(.., |dependency| finished.contains(&dependency.id))
            .collect();
    }
}

/// Receives requests to end generations of a channel.
///
/// A request is a permission. Ending the generation is correct even if the
/// other channel does not wait any more.
#[derive(Clone)]
pub struct GenerationRequests {
    channel: Arc<ChannelShared>,
    last: Option<u64>,
}

impl Debug for GenerationRequests {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GenerationRequests")
            .field("channel", &self.channel.id)
            .field("last", &self.last)
            .finish()
    }
}

impl GenerationRequests {
    /// Waits for a request to end a later generation than the last one that
    /// this method returned.
    ///
    /// Fails when the channel does not accept messages any more.
    pub async fn next(&mut self) -> Result<GenerationRequest, TransportError> {
        let request = poll_fn(|cx| {
            let mut state = self.channel.state.lock();
            state.send.poll_generation_request(self.last, cx.waker())
        })
        .await?;
        self.last = Some(request.end_through);
        Ok(request)
    }

    /// Returns the request for the highest generation so far.
    pub fn current(&self) -> Option<GenerationRequest> {
        self.channel.state.lock().send.generation_request()
    }
}

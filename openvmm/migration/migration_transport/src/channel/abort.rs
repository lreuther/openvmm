// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Abort of a transfer.
//!
//! An abort ends all channels with the scope
//! [`AbortScope::Affected`](crate::AbortScope::Affected) on both nodes, while
//! the other channels keep working. It has these steps:
//!
//! 1. A node fails all operations of the channels and sends `ABORT`. The peer
//!    then does the same.
//! 2. Each node removes the frames that it has not started to send, and reports
//!    in `ABORT_CUT` how many frames it has sent on each channel.
//! 3. Each node discards the frames that still arrive. A channel is retired
//!    when all frames that the peer reported have arrived.
//!
//! `ABORT` overtakes all other control frames, but `ABORT_CUT` does not. So the
//! peer knows all channels that `ABORT_CUT` names, or has retired them.

use super::ChannelShared;
use super::SendClose;
use super::table::ChannelTable;
use super::table::KeyState;
use super::table::Proposal;
use crate::AbortReason;
use crate::ChannelId;
use crate::ChannelViolation;
use crate::ProtocolError;
use crate::Signal;
use crate::TransportError;
use crate::backend::CutScope;
use crate::buffer::PoolBuffer;
use crate::core::Core;
use crate::sync::receive::Arrival;
use crate::wake::WakeList;
use crate::wake::register;
use inspect::Inspect;
use migration_transport_protocol::control::AbortCutEntry;
use migration_transport_protocol::control::AbortScope;
use migration_transport_protocol::control::CloseMode;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::MAX_ABORT_CUT_ENTRIES;
use migration_transport_protocol::control::MAX_ABORT_TEXT;
use migration_transport_protocol::header::FrameType;
use pal_async::timer::Instant;
use std::collections::HashSet;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;
use tracing::Instrument;

/// The progress of an abort. Part of the channel table.
pub(super) struct AbortState {
    /// The error of all affected operations.
    pub error: TransportError,
    started: Instant,
    /// This node reported what it sent.
    reported: bool,
    /// The peer sent `ABORT`.
    peer_aborted: bool,
    /// The peer reported everything that it sent.
    peer_reported: bool,
    /// The aborted channels that are not retired.
    channels: HashSet<ChannelId>,
    /// Aborted proposals of the peer that this node had not opened. The peer
    /// still reports that it sent nothing.
    unopened: HashSet<ChannelId>,
}

impl Inspect for AbortState {
    fn inspect(&self, req: inspect::Request<'_>) {
        req.respond()
            .display("reason", &self.error)
            .field("elapsed", Instant::now().saturating_sub(self.started))
            .field("is_complete", self.is_quiet())
            .field("reported", self.reported)
            .field("peer_reported", self.peer_reported)
            .field("draining_channels", self.channels.len())
            .field("unopened_channels", self.unopened.len());
    }
}

impl AbortState {
    /// Returns whether no frame of an aborted channel is in flight on either
    /// node.
    fn is_quiet(&self) -> bool {
        self.reported && self.peer_reported && self.channels.is_empty() && self.unopened.is_empty()
    }

    /// Returns whether this node still has to send a report.
    pub fn is_reporting(&self) -> bool {
        !self.reported
    }
}

impl ChannelTable {
    /// Returns the error for new channels that an abort affects.
    pub(super) fn abort_error(&self) -> Option<&TransportError> {
        self.abort.as_ref().map(|abort| &abort.error)
    }

    /// Returns the wakers to call if the abort is complete.
    fn quiesced(&mut self) -> Vec<Waker> {
        if self.abort.as_ref().is_some_and(AbortState::is_quiet) {
            std::mem::take(&mut self.quiesced_waiters)
        } else {
            Vec::new()
        }
    }

    /// Records that an aborted channel is retired. Returns the wakers to call
    /// after the lock is released.
    pub(super) fn abort_retired(&mut self, id: ChannelId) -> Vec<Waker> {
        if let Some(abort) = &mut self.abort {
            abort.channels.remove(&id);
        }
        self.quiesced()
    }

    /// Records a proposal that crossed the abort. Returns whether the abort
    /// affects it.
    pub(super) fn abort_proposal(
        &mut self,
        id: ChannelId,
        scope: AbortScope,
        limit: u32,
    ) -> Result<bool, ProtocolError> {
        let Some(abort) = &mut self.abort else {
            return Ok(false);
        };
        if scope != AbortScope::Affected {
            return Ok(false);
        }
        if abort.peer_reported {
            // The report of the peer would have to contain it.
            return Err(ChannelViolation::InvalidProposal.on(id));
        }
        if abort.unopened.len() >= limit as usize {
            return Err(ProtocolError::LimitExceeded("channel proposals"));
        }
        abort.unopened.insert(id);
        Ok(true)
    }

    /// Records that the peer sent nothing on a proposal that this node never
    /// opened. Returns the wakers to call after the lock is released, or `None`
    /// if there is no such proposal.
    pub(super) fn abort_unopened_closed(&mut self, id: ChannelId) -> Option<Vec<Waker>> {
        if self.abort.as_mut()?.unopened.remove(&id) {
            Some(self.quiesced())
        } else {
            None
        }
    }
}

/// Aborts all affected channels, unless this happened before.
pub(crate) fn abort(core: &Arc<Core>, reason: AbortReason, by_peer: bool) {
    let mut channels = Vec::new();
    let mut requests = Vec::new();
    let mut undelivered = Vec::new();
    // Channels without any state on this node. The peer still expects a report.
    let mut unused = Vec::new();
    let error = TransportError::Aborted {
        by_peer,
        reason: reason.clone(),
    };
    let is_reporting = {
        let mut wakes = WakeList::new();
        let mut table = core.table.lock();
        let table = &mut *table;
        if table.abort.is_some() || table.is_failed() {
            return;
        }
        for (id, channel) in &table.channels {
            if channel.config.abort_scope == AbortScope::Affected
                && channel.abort(&error, &mut undelivered, &mut wakes)
            {
                channels.push((*id, channel.clone()));
            }
        }
        table.keys.retain(|_, state| match state {
            KeyState::Open(id) => !channels.iter().any(|(aborted, _)| aborted == id),
            KeyState::Opening(request) => {
                let is_affected = request.config.abort_scope == AbortScope::Affected;
                if is_affected {
                    requests.push(request.clone());
                }
                !is_affected
            }
        });
        for (id, proposal) in &mut table.proposals {
            match proposal {
                Proposal::Waiting(request)
                    if request.config.abort_scope == AbortScope::Affected =>
                {
                    *proposal = Proposal::Aborted;
                }
                // The peer rejects it, or closes it if it has aborted before.
                Proposal::Crossed => unused.push(*id),
                _ => {}
            }
        }
        let unopened: HashSet<_> = table
            .pending
            .extract_if(|_, proposal| proposal.agreement.abort_scope == AbortScope::Affected)
            .map(|(_, proposal)| proposal.id)
            .collect();
        unused.extend(&unopened);
        // After `GOODBYE`, this node must not send anything, and it has no
        // channels that the peer waits for.
        let is_reporting = !table.goodbye;
        table.abort = Some(AbortState {
            error: error.clone(),
            started: Instant::now(),
            reported: !is_reporting,
            peer_aborted: false,
            peer_reported: false,
            channels: channels.iter().map(|(id, _)| *id).collect(),
            unopened,
        });
        if is_reporting {
            let text = &reason.text[..reason.text.floor_char_boundary(MAX_ABORT_TEXT)];
            core.control.send_urgent(&ControlMessage::Abort {
                code: reason.code,
                text,
            });
        }
        is_reporting
    };
    tracing::info!(
        instance_id = core.config.instance_id,
        by_peer,
        %reason,
        channels = channels.len(),
        "migration transfer is aborted"
    );

    drop(undelivered);
    for (_, channel) in &channels {
        channel.close_pools();
    }
    for request in requests {
        request.complete(Err(error.clone().into()));
    }
    if is_reporting {
        let span = tracing::info_span!(parent: &core.span, "abort", by_peer);
        let core = core.clone();
        core.clone().spawn(
            "migration-abort",
            async move {
                report(&core, channels, unused).await;
                quiesced(&core).await;
            }
            .instrument(span),
        );
    }
}

/// Stops sending on the aborted channels, and reports what was sent.
async fn report(
    core: &Arc<Core>,
    channels: Vec<(ChannelId, Arc<ChannelShared>)>,
    unused: Vec<ChannelId>,
) {
    let ids: Vec<_> = channels.iter().map(|(id, _)| *id).collect();
    let cuts = core.io().cut(&ids, CutScope::All).await;
    let mut entries: Vec<_> = cuts
        .into_iter()
        .map(|cut| (cut.channel, cut.data_frames, cut.terminal_frames))
        .chain(unused.into_iter().map(|id| (id, 0, 0)))
        .map(|(channel, data_frames, terminal_frames)| AbortCutEntry {
            channel: channel.0.into(),
            reserved: 0.into(),
            data_frames: data_frames.into(),
            terminal_frames: terminal_frames.into(),
        })
        .collect();
    let last = entries.split_off(entries.len().saturating_sub(MAX_ABORT_CUT_ENTRIES));
    {
        let mut wakes = WakeList::new();
        let mut table = core.table.lock();
        for entries in entries.chunks(MAX_ABORT_CUT_ENTRIES) {
            core.control.send_internal(&ControlMessage::AbortCut {
                last: false,
                entries,
            });
        }
        core.control.send_internal(&ControlMessage::AbortCut {
            last: true,
            entries: &last,
        });
        table.abort.as_mut().expect("abort has started").reported = true;
        wakes.extend(table.quiesced());
    }
    for (_, channel) in channels {
        channel.on_abort_reported();
    }
    core.try_goodbye();
}

/// Returns whether an abort takes longer than `timeout`.
pub(crate) fn is_overdue(core: &Core, timeout: Duration, now: Instant) -> bool {
    let table = core.table.lock();
    table
        .abort
        .as_ref()
        .is_some_and(|abort| !abort.is_quiet() && now.saturating_sub(abort.started) >= timeout)
}

/// Waits until no frame of an aborted channel is in flight on either node, or
/// the instance ended.
pub(crate) async fn quiesced(core: &Core) {
    poll_fn(|cx| {
        let mut table = core.table.lock();
        if table.ended || table.abort.as_ref().is_some_and(AbortState::is_quiet) {
            return Poll::Ready(());
        }
        register(&mut table.quiesced_waiters, cx.waker());
        Poll::Pending
    })
    .await
}

// --- Control frames of the peer ---

/// Processes `ABORT`.
pub(crate) fn on_abort(core: &Arc<Core>, code: u32, text: &str) -> Result<(), ProtocolError> {
    let reason = AbortReason {
        code,
        text: text.to_owned(),
    };
    // Has no effect if this node aborted first.
    abort(core, reason.clone(), true);
    if let Some(abort) = &mut core.table.lock().abort
        && std::mem::replace(&mut abort.peer_aborted, true)
    {
        return Err(ProtocolError::UnexpectedFrame(FrameType::ABORT));
    }
    core.signals.send_critical(Signal::PeerAbort { reason });
    Ok(())
}

/// Processes `ABORT_CUT`.
pub(crate) fn on_abort_cut(
    core: &Core,
    last: bool,
    entries: &[AbortCutEntry],
) -> Result<(), ProtocolError> {
    {
        let table = core.table.lock();
        let is_expected = table
            .abort
            .as_ref()
            .is_some_and(|abort| abort.peer_aborted && !abort.peer_reported);
        if !is_expected {
            return Err(ProtocolError::UnexpectedFrame(FrameType::ABORT_CUT));
        }
    }
    for entry in entries {
        let id = ChannelId(entry.channel.get());
        let (data, terminal) = (entry.data_frames.get(), entry.terminal_frames.get());
        let channel = {
            let mut wakes = WakeList::new();
            let mut table = core.table.lock();
            if let Some(quiesced) = table.abort_unopened_closed(id) {
                wakes.extend(quiesced);
                if (data, terminal) != (0, 0) {
                    return Err(ChannelViolation::InvalidCount(data.max(terminal)).on(id));
                }
                continue;
            }
            table.lookup(id).map_err(|violation| violation.on(id))?
        };
        // The peer can report a channel that this node has retired.
        if let Some(channel) = channel {
            channel
                .on_abort_cut(data, terminal)
                .map_err(|violation| violation.on(id))?;
        }
    }
    if last {
        peer_reported(core);
    }
    Ok(())
}

/// Records that no more reports of the peer follow.
pub(crate) fn peer_reported(core: &Core) {
    let mut wakes = WakeList::new();
    let mut table = core.table.lock();
    if let Some(abort) = &mut table.abort {
        abort.peer_reported = true;
        wakes.extend(table.quiesced());
    }
}

impl ChannelShared {
    /// Fails all operations. Returns `false` if the channel ended before.
    ///
    /// The frames in flight are still counted. The caller must call
    /// [`Self::on_abort_reported`] when the peer knows what this node sent.
    fn abort(
        &self,
        error: &TransportError,
        undelivered: &mut Vec<Arrival<PoolBuffer>>,
        wakes: &mut WakeList,
    ) -> bool {
        let mut state = self.state.lock();
        if state.failed || state.retired {
            return false;
        }
        state.abort = Some(ChannelAbort::default());
        state.send.fail(error.clone(), wakes);
        state.send.abort_requests(error, wakes);
        undelivered.extend(state.receive.end(error.clone(), wakes));
        true
    }

    /// Records that the peer knows what this node sent.
    fn on_abort_reported(self: &Arc<Self>) {
        {
            let mut state = self.state.lock();
            state.send_close = SendClose::Closed;
            state.abort.as_mut().expect("channel is aborted").reported = true;
        }
        self.check_retired();
    }

    /// Processes what the peer sent on the channel.
    fn on_abort_cut(self: &Arc<Self>, data: u64, terminal: u64) -> Result<(), ChannelViolation> {
        {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            if state.failed {
                return Ok(());
            }
            let received = state.received_terminals;
            let expected = received..=received + state.send.requests() as u64;
            let Some(abort) = &mut state.abort else {
                return Err(ChannelViolation::InvalidState);
            };
            if abort.peer_terminals.is_some() {
                return Err(ChannelViolation::InvalidState);
            }
            if !expected.contains(&terminal) {
                return Err(ChannelViolation::InvalidCount(terminal));
            }
            abort.peer_terminals = Some(terminal);
            match state.receive.transmitted() {
                // The peer closed the channel before the abort.
                Some(transmitted) if transmitted == data => {}
                Some(_) => return Err(ChannelViolation::InvalidCount(data)),
                None => state.receive.close(CloseMode::Reset, data, &mut wakes)?,
            }
        }
        self.check_retired();
        Ok(())
    }
}

/// The state of an aborted channel.
#[derive(Default)]
pub(super) struct ChannelAbort {
    /// The peer knows what this node sent.
    pub reported: bool,
    /// The number of terminal frames that the peer sent.
    pub peer_terminals: Option<u64>,
}

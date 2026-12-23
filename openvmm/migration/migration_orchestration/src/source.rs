// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The source of a migration.

use crate::protocol::Hello;
use crate::protocol::MEMORY_CHUNK;
use crate::protocol::Prepare;
use crate::protocol::Reply;
use crate::protocol::Request;
use crate::protocol::STATE_CHUNK;
use crate::session::COMPARISON_STEP;
use crate::session::CONNECTION_STEP;
use crate::session::Channels;
use crate::session::Control;
use crate::session::Session;
use crate::session::Timeouts;
use crate::session::cancelled;
use crate::session::decode;
use crate::session::encode;
use futures::FutureExt;
use guestmem::GuestMemory;
use mesh::CancelContext;
use mesh::rpc::RpcSend;
use migration_transport::Channel;
use migration_transport::GuestRange;
use migration_transport::Message;
use migration_transport::Role;
use migration_transport::SendOptions;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::SavedVm;
use openvmm_defs::migration::SourceRequest;
use openvmm_defs::migration::StartMigrationParams;
use openvmm_defs::migration::TransferResult;
use openvmm_defs::migration::VmMemory;
use std::time::Instant;

/// Runs the source until the transfer has ended on this node.
///
/// `owner` receives the requests that change the VM. `guest_halted` receives an
/// error if the guest changes its power state while the VM still runs. If its
/// sender is dropped, the VM does not exist any more, and the attempt ends.
pub async fn run_source(
    params: StartMigrationParams,
    vm: VmMemory,
    guest_memory: GuestMemory,
    owner: mesh::Sender<SourceRequest>,
    mut guest_halted: mesh::OneshotReceiver<MigrationError>,
) {
    let StartMigrationParams {
        request,
        mut cancel,
        events,
    } = params;
    let timeouts = Timeouts::new(&request);
    let mut source = Source {
        session: Session::new(Role::Source, timeouts, events),
        owner,
        blackout: false,
    };
    let transfer = source.transfer(
        request.migration_id,
        request.backend,
        Hello::new(&vm, request.settings),
        vm,
        guest_memory,
        timeouts,
    );
    // Until here, a failure on either node leaves the VM on this one. A
    // cancellation has no effect on what follows.
    let halted = (&mut guest_halted).map(|halted| match halted {
        Ok(error) => error,
        Err(_) => owner_gone(),
    });
    let transferred = futures::select_biased! {
        result = transfer.fuse() => result,
        error = halted.fuse() => Err(error),
        _ = cancel.cancelled().fuse() => Err(cancelled(Role::Source)),
    };
    match transferred {
        Ok(control) => source.hand_over(control, guest_halted).await,
        Err(error) => source.recover(error).await,
    }
}

struct Source {
    session: Session,
    owner: mesh::Sender<SourceRequest>,
    /// The start of the blackout was reported.
    blackout: bool,
}

impl Source {
    /// Transfers everything. Afterwards, the destination could run the VM.
    async fn transfer(
        &mut self,
        id: String,
        backend: migration_transport_defs::BackendHandle,
        hello: Hello,
        vm: VmMemory,
        guest_memory: GuestMemory,
        timeouts: Timeouts,
    ) -> Result<Control, MigrationError> {
        // Both steps have one limit together.
        let mut setup = CancelContext::new().with_timeout(timeouts.setup);
        let channels = setup
            .until_cancelled(self.session.establish(&id, backend, guest_memory))
            .await
            .map_err(|_| self.session.setup_timed_out(CONNECTION_STEP))??;
        setup
            .until_cancelled(request(
                &self.session,
                &channels.control,
                Request::Hello(hello),
            ))
            .await
            .map_err(|_| self.session.setup_timed_out(COMPARISON_STEP))??;
        self.session.event(MigrationEventKind::SetupDone);
        let Channels {
            control,
            memory,
            state,
        } = channels;

        self.owner
            .call(SourceRequest::Stop, ())
            .await
            .map_err(|_| owner_gone())??;
        self.blackout = true;
        self.session.event(MigrationEventKind::BlackoutStarted);
        // The save can write to guest memory, so the memory follows.
        let saved = self
            .owner
            .call(SourceRequest::Save, ())
            .await
            .map_err(|_| owner_gone())??;

        let started = Instant::now();
        self.session
            .event(MigrationEventKind::MemoryTransferStarted);
        self.send_memory(memory, &vm).await?;
        self.session.event(MigrationEventKind::FirstMemoryPassDone);
        self.send_state(state, &saved).await?;
        tracing::info!(
            memory_bytes = vm.ram.iter().map(|range| range.len()).sum::<u64>(),
            state_bytes = saved.state.len(),
            duration_ms = started.elapsed().as_millis() as u64,
            "sent the memory and the state of the VM"
        );
        let prepare = Prepare {
            state_size: saved.state.len() as u64,
            running: saved.running,
        };
        request(&self.session, &control, Request::Prepare(prepare)).await?;
        self.owner
            .call(SourceRequest::Release, ())
            .await
            .map_err(|_| owner_gone())??;
        Ok(control)
    }

    /// Declares that the destination may run the VM. From now on, this node
    /// never runs it without the client.
    async fn hand_over(
        mut self,
        control: Control,
        guest_halted: mesh::OneshotReceiver<MigrationError>,
    ) {
        self.session
            .event(MigrationEventKind::OwnershipTransferReady);
        let result = futures::select_biased! {
            result = request(&self.session, &control, Request::Ready).fuse() => result,
            // The stopped VM cannot halt, so its owner stopped it.
            _ = guest_halted.fuse() => Err(owner_gone()),
        };
        let result = match result {
            Ok(()) => TransferResult::Succeeded,
            Err(error) => {
                tracing::warn!(
                    error = &error as &dyn std::error::Error,
                    reason = ?error.reason,
                    "the other node did not confirm the transfer, waiting for the client"
                );
                // Has no effect if the destination already has the confirmation.
                self.session.abort(&error);
                TransferResult::Ended(error)
            }
        };
        // The owner accepts the decision of the client only after this.
        drop(self.owner);
        self.session.transfer_ended(result);
        self.session.close().await;
    }

    /// Continues the VM on this node.
    async fn recover(mut self, error: MigrationError) {
        tracing::warn!(
            error = &error as &dyn std::error::Error,
            reason = ?error.reason,
            "migration ended, the VM stays on this node"
        );
        self.session.abort(&error);
        // Also if the VM never stopped, because this ends the attempt for the
        // owner. Fails only if the worker stops.
        let running = self.owner.call(SourceRequest::Continue, ()).await;
        if self.blackout {
            let running = running.unwrap_or(false);
            self.session
                .event(MigrationEventKind::BlackoutEnded { running });
        }
        drop(self.owner);
        self.session.transfer_ended(TransferResult::Ended(error));
        self.session.close().await;
    }

    async fn send_memory(&mut self, memory: Channel, vm: &VmMemory) -> Result<(), MigrationError> {
        let (sender, _receiver) = memory.split();
        for ram in &vm.ram {
            let mut gpa = ram.start();
            while gpa < ram.end() {
                let len = (ram.end() - gpa).min(MEMORY_CHUNK);
                let header = gpa.to_le_bytes();
                let message = Message::new()
                    .copy(&header)
                    .guest_range(GuestRange { gpa, len });
                let _ticket = self
                    .session
                    .step(
                        "transfer of the memory",
                        sender.send(message, &SendOptions::default()),
                    )
                    .await?;
                gpa += len;
                self.session.progress();
            }
        }
        // Completes when the destination wrote everything.
        self.session
            .step("transfer of the memory", sender.finish())
            .await
    }

    async fn send_state(&self, state: Channel, saved: &SavedVm) -> Result<(), MigrationError> {
        let (sender, _receiver) = state.split();
        for part in saved.state.chunks(STATE_CHUNK as usize) {
            let _ticket = self
                .session
                .step(
                    "transfer of the state",
                    sender.send(Message::new().copy(part), &SendOptions::default()),
                )
                .await?;
        }
        self.session
            .step("transfer of the state", sender.finish())
            .await
    }
}

pub(crate) async fn request(
    session: &Session,
    control: &Control,
    request: Request,
) -> Result<(), MigrationError> {
    let name = match &request {
        Request::Hello(_) => COMPARISON_STEP,
        Request::Prepare(_) => "check of the memory and the state",
        Request::Ready => "confirmation of the transfer",
    };
    let content = encode(request);
    let message = Message::new().copy(&content);
    let reply = session
        .step(
            name,
            control.sender.request(message, &SendOptions::default()),
        )
        .await?;
    decode::<Reply>(reply.data()).map_err(|error| {
        MigrationError::new(
            MigrationErrorReason::ProtocolViolation,
            Some(Role::Destination),
            "the other node sent invalid data",
        )
        .with(MigrationErrorItem::from_error(name, &error))
    })?;
    reply.ack();
    Ok(())
}

/// Returns the error of an attempt whose VM does not exist any more. The VM
/// worker ends while an attempt is active only if a client stops the VM.
fn owner_gone() -> MigrationError {
    cancelled(Role::Source)
}

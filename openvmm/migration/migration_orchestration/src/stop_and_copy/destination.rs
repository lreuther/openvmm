// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The destination of a migration.

use super::protocol::CONTROL_CHANNEL;
use super::protocol::Hello;
use super::protocol::MAX_STATE;
use super::protocol::MEMORY_CHANNEL;
use super::protocol::MEMORY_HEADER;
use super::protocol::Prepare;
use super::protocol::Reply;
use super::protocol::Request;
use super::protocol::STATE_CHANNEL;
use super::session::COMPARISON_STEP;
use super::session::CONNECTION_STEP;
use super::session::Channels;
use super::session::Control;
use super::session::Session;
use super::session::Timeouts;
use super::session::cancelled;
use super::session::decode;
use super::session::encode;
use super::session::incompatible;
use futures::FutureExt;
use guestmem::GuestMemory;
use memory_range::MemoryRange;
use mesh::CancelContext;
use migration_transport::Channel;
use migration_transport::ChannelReceiver;
use migration_transport::Message;
use migration_transport::ReceivedMessage;
use migration_transport::Role;
use migration_transport::SendOptions;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::StartMigrationParams;
use openvmm_defs::migration::TransferResult;
use openvmm_defs::migration::VmMemory;

/// What the destination needs to run the VM, except for its memory.
#[derive(Debug)]
pub struct MigratedVm<T> {
    /// The decoded state.
    pub state: T,
    /// Whether to run the VM.
    pub running: bool,
}

/// Runs the destination until the transfer has ended on this node.
///
/// `decode_state` checks and decodes the state while the source can still
/// continue the VM. `done` receives the VM only after the source has confirmed
/// that this node may run it.
pub async fn run_destination<T>(
    params: StartMigrationParams,
    vm: VmMemory,
    guest_memory: GuestMemory,
    decode_state: impl FnOnce(&[u8]) -> Result<T, MigrationErrorItem>,
    done: mesh::OneshotSender<Result<MigratedVm<T>, MigrationError>>,
) where
    T: 'static + Send,
{
    let StartMigrationParams {
        request,
        mut cancel,
        events,
    } = params;
    let timeouts = Timeouts::new(&request);
    let mut destination = Destination {
        session: Session::new(Role::Destination, timeouts, events),
        guest_memory: guest_memory.clone(),
    };
    let transfer = destination.transfer(
        request.migration_id,
        request.backend,
        Hello::new(&vm, request.settings),
        vm,
        guest_memory,
        decode_state,
        timeouts,
    );
    let result = futures::select_biased! {
        result = transfer.fuse() => result,
        _ = cancel.cancelled().fuse() => Err(cancelled(Role::Destination)),
    };
    let mut session = destination.session;
    match result {
        Ok((vm, ready, _control)) => {
            session.event(MigrationEventKind::OwnershipTransferReady);
            session.transfer_ended(TransferResult::Succeeded);
            done.send(Ok(vm));
            // If the source does not learn of it, its client decides.
            let step = "confirmation of the transfer";
            if let Err(error) = session.step(step, reply(ready)).await {
                tracing::warn!(
                    error = &error as &dyn std::error::Error,
                    "failed to confirm the end of the transfer"
                );
            }
            session.close().await;
        }
        Err(error) => {
            tracing::warn!(
                error = &error as &dyn std::error::Error,
                reason = ?error.reason,
                "migration ended without the VM"
            );
            session.abort(&error);
            session.transfer_ended(TransferResult::Ended(error.clone()));
            session.close().await;
            done.send(Err(error));
        }
    }
}

struct Destination {
    session: Session,
    guest_memory: GuestMemory,
}

impl Destination {
    /// Receives everything. Returns after the source is ready, with the message
    /// that says so.
    async fn transfer<T>(
        &mut self,
        id: String,
        backend: migration_transport_defs::BackendHandle,
        local: Hello,
        vm: VmMemory,
        guest_memory: GuestMemory,
        decode_state: impl FnOnce(&[u8]) -> Result<T, MigrationErrorItem>,
        timeouts: Timeouts,
    ) -> Result<(MigratedVm<T>, ReceivedMessage, Control), MigrationError> {
        // Both steps have one limit together.
        let mut setup = CancelContext::new().with_timeout(timeouts.setup);
        let mut channels = setup
            .until_cancelled(self.session.establish(&id, backend, guest_memory))
            .await
            .map_err(|_| self.session.setup_timed_out(CONNECTION_STEP))??;
        let (hello, message) = setup
            .until_cancelled(self.receive(COMPARISON_STEP, &mut channels.control))
            .await
            .map_err(|_| self.session.setup_timed_out(COMPARISON_STEP))??;
        let Request::Hello(hello) = hello else {
            return Err(unexpected(COMPARISON_STEP));
        };
        let items = hello.differences(&local);
        if !items.is_empty() {
            return Err(MigrationError {
                items,
                ..incompatible(Some(Role::Destination))
            });
        }
        self.reply(message).await?;
        self.session.event(MigrationEventKind::SetupDone);

        let Channels {
            mut control,
            memory,
            state,
        } = channels;
        self.receive_memory(memory, &vm).await?;
        let state = self.receive_state(state).await?;
        let step = "check of the memory and the state";
        let (request, message) = self.receive(step, &mut control).await?;
        let Request::Prepare(Prepare {
            state_size,
            running,
        }) = request
        else {
            return Err(unexpected(step));
        };
        if state_size != state.len() as u64 {
            let error = format!("{} of {state_size} bytes arrived", state.len());
            return Err(violation(STATE_CHANNEL, error));
        }
        let state = decode_state(&state).map_err(|error| {
            self.session
                .local(
                    MigrationErrorReason::StateInvalid,
                    "the saved state cannot be decoded",
                )
                .with(error)
        })?;
        self.reply(message).await?;

        let step = "confirmation of the transfer";
        let (Request::Ready, ready) = self.receive(step, &mut control).await? else {
            return Err(unexpected(step));
        };
        Ok((MigratedVm { state, running }, ready, control))
    }

    async fn receive(
        &self,
        step: &str,
        control: &mut Control,
    ) -> Result<(Request, ReceivedMessage), MigrationError> {
        let message = self
            .session
            .step(step, control.receiver.recv())
            .await?
            .ok_or_else(|| violation(CONTROL_CHANNEL, "the channel ended too early"))?;
        let request = decode(message.data()).map_err(|error| violation(CONTROL_CHANNEL, error))?;
        Ok((request, message))
    }

    async fn reply(&self, message: ReceivedMessage) -> Result<(), MigrationError> {
        self.session.step("reply", reply(message)).await
    }

    async fn receive_memory(
        &mut self,
        memory: Channel,
        vm: &VmMemory,
    ) -> Result<(), MigrationError> {
        let invalid = |error: String| violation(MEMORY_CHANNEL, error);
        let (_sender, mut receiver) = memory.split();
        let ram_size = vm.ram.iter().map(|range| range.len()).sum::<u64>();
        // Each page must arrive exactly once. The limit for the size also limits
        // the number of ranges.
        let mut received = Vec::new();
        let mut received_size = 0;
        while let Some(message) = self.next("transfer of the memory", &mut receiver).await? {
            let size = message.data().len();
            let (header, content) = message
                .data()
                .split_at_checked(MEMORY_HEADER)
                .ok_or_else(|| invalid(format!("a message has only {size} bytes")))?;
            let gpa = u64::from_le_bytes(header.try_into().expect("size is checked"));
            let range = gpa
                .checked_add(content.len() as u64)
                .and_then(|end| MemoryRange::try_new(gpa..end).ok())
                .filter(|range| !range.is_empty() && vm.ram.iter().any(|r| r.contains(range)))
                .ok_or_else(|| {
                    invalid(format!(
                        "{} bytes at {gpa:#x} are not a part of the guest memory",
                        content.len()
                    ))
                })?;
            received_size += range.len();
            if received_size > ram_size {
                return Err(invalid(format!("more than {ram_size} bytes arrived")));
            }
            self.guest_memory.write_at(gpa, content).map_err(|error| {
                self.session
                    .local(
                        MigrationErrorReason::GuestMemoryAccess,
                        "the guest memory cannot be written",
                    )
                    .with(MigrationErrorItem::from_error(range.to_string(), &error))
            })?;
            received.push(range);
            message.ack();
            self.session.progress();
        }
        received.sort_by_key(|range| range.start());
        // The size is not larger than the one of the guest memory. If something
        // arrived twice, something else is therefore missing.
        let received = memory_range::flatten_ranges(received);
        match memory_range::subtract_ranges(vm.ram.iter().copied(), received).next() {
            Some(range) => Err(invalid(format!("the range {range} is missing"))),
            None => Ok(()),
        }
    }

    async fn receive_state(&self, state: Channel) -> Result<Vec<u8>, MigrationError> {
        let (_sender, mut receiver) = state.split();
        let mut content = Vec::new();
        while let Some(message) = self.next("transfer of the state", &mut receiver).await? {
            if (content.len() + message.data().len()) as u64 > MAX_STATE {
                let error = format!("more than {MAX_STATE} bytes arrived");
                return Err(violation(STATE_CHANNEL, error));
            }
            content.extend_from_slice(message.data());
            message.ack();
        }
        Ok(content)
    }

    async fn next(
        &self,
        step: &str,
        receiver: &mut ChannelReceiver,
    ) -> Result<Option<ReceivedMessage>, MigrationError> {
        self.session.step(step, receiver.recv()).await
    }
}

async fn reply(message: ReceivedMessage) -> Result<(), migration_transport::TransportError> {
    let content = encode(Reply {});
    message
        .respond(Message::new().copy(&content), &SendOptions::default())
        .await
}

/// Returns an error for data that the source must not send.
fn violation(channel: &str, error: impl std::fmt::Display) -> MigrationError {
    MigrationError::new(
        MigrationErrorReason::ProtocolViolation,
        Some(Role::Source),
        "the other node sent invalid data",
    )
    .with(MigrationErrorItem::new(channel, error))
}

fn unexpected(step: &str) -> MigrationError {
    violation(
        CONTROL_CHANNEL,
        format_args!("unexpected request, instead of: {step}"),
    )
}

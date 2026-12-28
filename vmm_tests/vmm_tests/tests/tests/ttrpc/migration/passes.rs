// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests with memory passes: the source sends the memory while the guest runs.
//!
//! The guest changes files all the time, and checks each of them before it changes
//! it again. A page that the migration loses is therefore found soon after it. Most
//! tests also let the nodes compare the complete memory.

use super::*;

impl Lab {
    /// Prepares the lab: The guest changes its memory, and the source uses memory
    /// passes with the default policy.
    pub(super) async fn with_passes(mut self) -> anyhow::Result<Self> {
        if self.allow_post_copy {
            // Post-copy does not happen, because the passes reach the target, or fail. But
            // the destination receives the memory in another way.
            self.client_options = &["--not-ready", "post-copy"];
            self.options = vmservice::MigrationSourceOptions {
                readiness: Some(vmservice::MigrationReadinessPolicy {
                    not_ready_action: vmservice::MigrationNotReadyAction::PostCopy.into(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            self.source.console.command("write-load")?;
            self.check_load(&self.source).await?;
            return Ok(self);
        }
        self.client_options = &["--verify-checksums"];
        self.options = vmservice::MigrationSourceOptions {
            verify_memory_checksums: true,
            ..Default::default()
        };
        self.source.console.command("write-load")?;
        self.check_load(&self.source).await?;
        Ok(self)
    }

    /// Starts an attempt that stalls in the first pass. The guest still runs.
    async fn start_stalled_pass(&self, timeouts: Timeouts) -> anyhow::Result<Relay> {
        let relay = self.start_relay(timeouts).await?;
        let status = self.source.vmm.status(ID).await?;
        anyhow::ensure!(status.phase() == Phase::Transfer, "{status:?}");
        anyhow::ensure!(!status.ownership_transfer_ready, "{status:?}");
        self.wait_for_ticks(&self.source, 5).await?;
        Ok(relay)
    }

    /// Starts an attempt that cannot reach the target. The guest changes its memory
    /// faster than the connection can send it.
    async fn start_too_slow(
        &mut self,
        not_ready_action: vmservice::MigrationNotReadyAction,
    ) -> anyhow::Result<()> {
        self.options.readiness = Some(vmservice::MigrationReadinessPolicy {
            target_transfer_ms: Some(1),
            max_passes: Some(3),
            not_ready_action: not_ready_action.into(),
            ..Default::default()
        });
        self.source.console.command("fast-load")?;
        self.create_destination().await?;
        let connections = self.connect(true).await?;
        connections.relay.context("no relay")?.slow_down();
        let timeouts = Timeouts::default();
        self.start(&self.destination, connections.destination, timeouts)
            .await?;
        self.start(&self.source, connections.source, timeouts).await
    }

    /// Waits until the guest has checked each file again, and changed it since.
    pub(super) async fn check_load(&self, node: &Node) -> anyhow::Result<()> {
        let count = |text: &str| text.matches("load done").count();
        let before = count(&node.console.text());
        self.poll(&format!("the load runs on the {}", node.name), || {
            Ok((count(&node.console.text()) > before + 1).then_some(()))
        })
        .await?;
        let text = node.console.text();
        anyhow::ensure!(!text.contains("load error"), "the guest lost memory");
        Ok(())
    }

    /// Checks that the attempt ended before the guest stopped. The guest runs on the
    /// source, although no client asked for this. The next attempt succeeds.
    async fn check_never_stopped(&self) -> anyhow::Result<()> {
        let source = &self.source.vmm;
        source.events_until(ID, Event::Ended).await?;
        let events = source.wait_events(ID, 0).await?.events;
        let stopped = events.iter().any(|e| e.kind() == Event::BlackoutStarted);
        anyhow::ensure!(!stopped, "{events:?}");
        let status = source.status(ID).await?;
        anyhow::ensure!(status.blackout_time.is_none(), "{status:?}");
        // Has no effect if the attempt has ended with its VM.
        self.destination.vmm.finalize(ID, Action::Stop).await?;
        self.check_moves().await
    }

    /// Moves the guest with the client.
    async fn check_moves(&self) -> anyhow::Result<()> {
        let verdicts = self.run_clients(async |relay| {
            relay.proceed();
            Ok(())
        });
        assert_eq!(verdicts.await?, [Verdict::Done; 2]);
        self.check_moved().await?;
        self.check_load(&self.destination).await
    }
}

lab_test!(migration_of_busy_vm, Protocol::Grpc, &[]);
/// The guest moves several times, with different numbers of threads. Without a separate
/// process for the VM, the next VM can only be created if nothing is left of the last
/// one.
async fn migration_of_busy_vm(lab: Lab) -> anyhow::Result<()> {
    let mut lab = lab.with_passes().await?;
    let checksum = lab.checksum(&lab.source).await?;
    let mut history = String::new();
    let options: [&[&str]; 4] = [
        &["--verify-checksums"],
        &["--verify-checksums", "--memory-walkers", "1"],
        &["--verify-checksums", "--memory-walkers", "8"],
        // Nothing of the migration takes part after the guest continues.
        &[],
    ];
    for options in options {
        lab.client_options = options;
        let verdicts = lab.run_clients(async |relay| {
            relay.proceed();
            Ok(())
        });
        assert_eq!(verdicts.await?, [Verdict::Done; 2]);
        lab.check_load(&lab.destination).await?;
        assert_eq!(lab.checksum(&lab.destination).await?, checksum);
        history += &lab.source.console.text();
        lab.swap();
    }
    check_counter(&(history + &lab.source.console.text()))?;
    lab.quit().await
}

lab_test!(migration_of_paused_vm, Protocol::Grpc, MULTI_PROCESS);
/// A paused VM stays paused. Its memory is sent in a pass, too.
pub(super) async fn migration_of_paused_vm(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_passes().await?;
    let pause = lab.source.vmm.client().call();
    let pause = pause.start(vmservice::Vm::PauseVm, ());
    pause.await.map_err(migration_client::CallError::from)?;
    lab.start_both().await?;
    let destination = &lab.destination.vmm;
    destination.finalize(ID, Action::Resume).await?;
    let state = lab.destination.vm_state().await?;
    assert_eq!(state, vmservice::VmState::Paused);
    assert!(!destination.status(ID).await?.vm_has_run);
    assert!(ticks(&lab.destination.console.text())?.is_empty());
    destination.resume_vm().await?;
    lab.check_moved().await?;
    lab.check_load(&lab.destination).await?;
    lab.quit().await
}

// ----- Policy -----

lab_test!(
    migration_target_is_not_reached,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// The client does not want a long blackout.
async fn migration_target_is_not_reached(lab: Lab) -> anyhow::Result<()> {
    let mut lab = lab.with_passes().await?;
    lab.start_too_slow(vmservice::MigrationNotReadyAction::Abort)
        .await?;
    let items = &[
        "limit",
        "passes",
        "remaining memory",
        "estimated transfer time",
    ];
    for node in [&lab.source, &lab.destination] {
        let (result, reason) = (Outcome::Failed, Reason::NotConverged);
        node.check_failed(result, reason, MigrationNode::Source, items)
            .await?;
    }
    lab.check_never_stopped().await?;
    lab.quit().await
}

lab_test!(migration_forced_blackout, Protocol::Grpc, MULTI_PROCESS);
/// The source stops the VM after the last pass, although much memory is left.
async fn migration_forced_blackout(lab: Lab) -> anyhow::Result<()> {
    let mut lab = lab.with_passes().await?;
    lab.start_too_slow(vmservice::MigrationNotReadyAction::StartBlackout)
        .await?;
    lab.destination.vmm.finalize(ID, Action::Resume).await?;
    let memory = lab.source.inspect("vm/migration/memory").await?;
    anyhow::ensure!(memory.contains("pass: 3"), "{memory}");
    lab.source.vmm.finalize(ID, Action::Stop).await?;
    lab.check_moved().await?;
    lab.check_load(&lab.destination).await?;
    lab.quit().await
}

// ----- Failures during a pass -----

/// Cancels a pass that is in progress.
async fn cancel_pass(lab: Lab, on: On) -> anyhow::Result<()> {
    let lab = lab.with_passes().await?;
    let relay = lab.start_stalled_pass(Timeouts::default()).await?;
    lab.node(on).vmm.cancel(ID).await?;
    relay.proceed();
    let cancelled_by = match on {
        On::Source => MigrationNode::Source,
        On::Destination => MigrationNode::Destination,
    };
    for node in [On::Source, On::Destination] {
        // Only this node knows the call.
        let items = match node == on {
            true => &["CancelMigration"][..],
            false => &[],
        };
        let cancelled = (Outcome::Cancelled, Reason::Cancelled);
        lab.node(node)
            .check_failed(cancelled.0, cancelled.1, cancelled_by, items)
            .await?;
    }
    lab.check_never_stopped().await?;
    lab.quit().await
}

lab_test!(
    migration_pass_cancelled_on_source,
    Protocol::Grpc,
    MULTI_PROCESS
);
pub(super) async fn migration_pass_cancelled_on_source(lab: Lab) -> anyhow::Result<()> {
    cancel_pass(lab, On::Source).await
}

lab_test!(
    migration_pass_cancelled_on_destination,
    Protocol::Grpc,
    MULTI_PROCESS
);
pub(super) async fn migration_pass_cancelled_on_destination(lab: Lab) -> anyhow::Result<()> {
    cancel_pass(lab, On::Destination).await
}

lab_test!(
    migration_guest_resets_in_pass,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// The reset takes effect, and the attempt ends.
pub(super) async fn migration_guest_resets_in_pass(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_passes().await?;
    let relay = lab.start_stalled_pass(Timeouts::default()).await?;
    lab.source.console.command("reset")?;
    relay.proceed();
    for node in [&lab.source, &lab.destination] {
        let (result, reason) = (Outcome::GuestInitiated, Reason::GuestInitiated);
        let error = node
            .check_failed(result, reason, MigrationNode::Source, &[])
            .await?;
        assert_eq!(error.guest_event(), vmservice::MigrationGuestEvent::Reset);
    }
    lab.second_boot().await?;
    lab.source.console.command("write-load")?;
    lab.check_never_stopped().await?;
    lab.quit().await
}

/// The connections fail during a pass.
async fn lose_connection(
    lab: Lab,
    timeouts: Timeouts,
    lose: impl AsyncFnOnce(&Lab, &Relay) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let lab = lab.with_passes().await?;
    let relay = lab.start_stalled_pass(timeouts).await?;
    lose(&lab, &relay).await?;
    lab.source.vmm.events_until(ID, Event::Ended).await?;
    let error = lab.source.vmm.status(ID).await?.error.context("no error")?;
    anyhow::ensure!(error.reason() == Reason::ConnectionLost, "{error:?}");
    lab.destination.vmm.events_until(ID, Event::Ended).await?;
    lab.check_never_stopped().await?;
    lab.quit().await
}

lab_test!(
    migration_pass_loses_connection,
    Protocol::Grpc,
    MULTI_PROCESS
);
pub(super) async fn migration_pass_loses_connection(lab: Lab) -> anyhow::Result<()> {
    lose_connection(lab, Timeouts::default(), async |_, relay| {
        relay.disconnect();
        Ok(())
    })
    .await
}

lab_test!(
    migration_pass_connection_is_silent,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// The connections stay open, but nothing arrives any more.
pub(super) async fn migration_pass_connection_is_silent(lab: Lab) -> anyhow::Result<()> {
    let timeouts = Timeouts {
        peer_ms: Some(2000),
        ..Default::default()
    };
    lose_connection(lab, timeouts, async |_, _| Ok(())).await
}

lab_test!(
    migration_pass_destination_terminates,
    Protocol::Grpc,
    MULTI_PROCESS
);
pub(super) async fn migration_pass_destination_terminates(lab: Lab) -> anyhow::Result<()> {
    lose_connection(lab, Timeouts::default(), async |lab, relay| {
        lab.destination.terminate_worker()?;
        relay.proceed();
        Ok(())
    })
    .await
}

lab_test!(
    migration_pass_source_is_removed,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// The VM is removed while the walkers read its memory.
pub(super) async fn migration_pass_source_is_removed(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_passes().await?;
    let relay = lab.start_stalled_pass(Timeouts::default()).await?;
    relay.slow_down();
    lab.source.vmm.teardown_vm().await?;
    let nodes = [
        (&lab.source, &["TeardownVM"][..]),
        (&lab.destination, &[][..]),
    ];
    for (node, items) in nodes {
        let (result, reason) = (Outcome::Cancelled, Reason::Cancelled);
        node.check_failed(result, reason, MigrationNode::Source, items)
            .await?;
    }
    lab.quit().await
}

lab_test!(
    migration_returns_to_source_after_passes,
    Protocol::Ttrpc,
    MULTI_PROCESS
);
/// The client returns to the source after a successful transfer. The tracking of the
/// memory ends while the guest runs again. The next attempt starts directly after it.
pub(super) async fn migration_returns_to_source_after_passes(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_passes().await?;
    lab.start_both().await?;
    let (source, destination) = (&lab.source.vmm, &lab.destination.vmm);
    destination.events_until(ID, Event::TransferEnded).await?;
    source.events_until(ID, Event::TransferEnded).await?;
    destination.finalize(ID, Action::Stop).await?;
    source.finalize(ID, Action::Resume).await?;
    source.events_until(ID, Event::Ended).await?;
    assert!(!destination.status(ID).await?.vm_has_run);
    lab.check_moves().await?;
    lab.quit().await
}

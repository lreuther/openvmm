// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests with a guest that runs on the destination before all of its memory has arrived.
//!
//! The guest changes much memory all the time, so that the rest after the first pass is
//! large. It also checks its files. If an access to a missing page does not wait, or gets
//! old content, a file is soon different, or the guest crashes.
//!
//! On Linux, these tests need read and write access to `/dev/userfaultfd`. The Guide
//! explains this. They fail without it.

use super::*;
use futures::FutureExt;
use migration_client::CallError;

/// The source uses post-copy after its first pass.
const CLIENT_OPTIONS: &[&str] = &[
    "--not-ready",
    "post-copy",
    "--max-passes",
    "1",
    "--target-ms",
    "1",
];
/// All pages are missing, except for the ones that the restore needs. The guest then runs
/// for a long time before its memory is complete.
pub(super) const ALL_PAGES: &str = "all_pages_missing";
const PAGES: u64 = MEMORY_MB * 256;

impl Lab {
    /// Prepares the lab: The guest changes its memory, and the source uses post-copy after
    /// its first pass.
    pub(super) async fn with_post_copy(mut self) -> anyhow::Result<Self> {
        self.client_options = CLIENT_OPTIONS;
        self.allow_post_copy = true;
        self.options = vmservice::MigrationSourceOptions {
            readiness: Some(vmservice::MigrationReadinessPolicy {
                target_transfer_ms: Some(1),
                max_passes: Some(1),
                not_ready_action: vmservice::MigrationNotReadyAction::PostCopy.into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        self.start_load().await?;
        Ok(self)
    }

    async fn start_load(&self) -> anyhow::Result<()> {
        self.source.console.command("write-load")?;
        self.source.console.command("fast-load")?;
        self.check_load(&self.source).await
    }

    fn readiness(&mut self) -> &mut vmservice::MigrationReadinessPolicy {
        self.options.readiness.get_or_insert_default()
    }

    /// Moves the guest with the client. Returns the status of the destination.
    async fn move_with_post_copy(&self) -> anyhow::Result<vmservice::MigrationPostCopyStatus> {
        let verdicts = self.run_clients(async |relay| {
            relay.proceed();
            Ok(())
        });
        assert_eq!(verdicts.await?, [Verdict::Done; 2]);
        self.check_load(&self.destination).await?;
        let mut last = None;
        for node in [&self.source, &self.destination] {
            let status = node.vmm.properties().await?.migration;
            let id = status.context("no migration")?.migration_id;
            last = Some(self.check_post_copy(node, &id).await?);
        }
        last.context("no status")
    }

    /// Checks the events and the status of an attempt that has ended with success.
    async fn check_post_copy(
        &self,
        node: &Node,
        id: &str,
    ) -> anyhow::Result<vmservice::MigrationPostCopyStatus> {
        let response = node.vmm.wait_events(id, 0).await?;
        let status = response.status.context("no status")?;
        let memory = status.post_copy.clone().context("no missing memory")?;
        tracing::info!(node = node.name, ?memory, blackout = ?status.blackout_time, "ended");
        // The guest changes memory after the last pass, so some pages are missing. How
        // many depends on the timing.
        anyhow::ensure!(memory.initial_missing_pages > 0, "{status:?}");
        anyhow::ensure!(memory.missing_pages == 0, "{status:?}");
        anyhow::ensure!(status.result() == Outcome::Succeeded, "{status:?}");
        let kinds = response.events.iter().map(|event| event.kind());
        let kinds = kinds.collect::<Vec<_>>();
        let position = |kind| kinds.iter().position(|&other| other == kind);
        let started = position(Event::PostCopyStarted);
        let runs = match node.name {
            "source" => position(Event::PeerBlackoutEnded),
            _ => position(Event::BlackoutEnded),
        };
        let ended = position(Event::TransferEnded);
        anyhow::ensure!(started.is_some() && started < runs, "{kinds:?}");
        anyhow::ensure!(started < ended, "{kinds:?}");
        Ok(memory)
    }

    /// Runs the guest on the destination while pages are missing. When `disturb` starts,
    /// nothing arrives any more. Also returns the result of `RESUME`.
    pub(super) async fn run_with_missing_pages(
        &self,
        disturb: impl AsyncFnOnce(&Relay) -> anyhow::Result<()>,
    ) -> anyhow::Result<Result<(), CallError>> {
        self.create_destination().await?;
        let connections = self.connect(true).await?;
        let relay = connections.relay.context("no relay")?;
        relay.slow_down();
        let timeouts = Timeouts::default();
        self.start(&self.destination, connections.destination, timeouts)
            .await?;
        self.start(&self.source, connections.source, timeouts)
            .await?;
        let destination = &self.destination.vmm;
        let resume = async { Ok(destination.finalize(ID, Action::Resume).await) };
        let disturb = async {
            let source = &self.source.vmm;
            destination.events_until(ID, Event::BlackoutEnded).await?;
            source.events_until(ID, Event::PeerBlackoutEnded).await?;
            relay.stall_after(1);
            for node in [source, destination] {
                let status = node.status(ID).await?;
                anyhow::ensure!(status.phase() == Phase::PostCopy, "{status:?}");
                let missing = status.post_copy.context("no missing memory")?;
                anyhow::ensure!(missing.missing_pages != 0, "{missing:?}");
            }
            disturb(&relay).await
        };
        let (resumed, ()) = futures::future::try_join(resume, disturb).await?;
        Ok(resumed)
    }

    /// Checks that the VM is lost, and that no node runs it again.
    pub(super) async fn check_lost(
        &self,
        id: &str,
        resumed: Result<(), CallError>,
    ) -> anyhow::Result<()> {
        let error = resumed.unwrap_err();
        let reason = error.error.as_ref().context("no reason")?.reason();
        anyhow::ensure!(reason == Reason::PagesLost, "{error}");
        self.check_source_waits(id).await?;
        let destination = &self.destination.vmm;
        // OpenVMM would end the process if the worker does not end by itself, but only later.
        let start = Instant::now();
        destination.events_until(id, Event::Ended).await?;
        let duration = start.elapsed();
        anyhow::ensure!(duration < STEP_TIMEOUT, "the worker needed {duration:?}");
        let status = destination.status(id).await?;
        let error = status.error.clone().context("no error")?;
        tracing::info!(
            error = describe_error(&error),
            "the destination lost the VM"
        );
        anyhow::ensure!(error.reason() == Reason::PagesLost, "{status:?}");
        anyhow::ensure!(status.vm_has_run, "{status:?}");
        let memory = status.post_copy.clone().context("no missing memory")?;
        anyhow::ensure!(memory.missing_pages != 0, "{status:?}");
        // Nothing of the guest is left.
        let ticks_before = ticks(&self.destination.console.text())?.len();
        PolledTimer::new(&self.driver)
            .sleep(Duration::from_millis(500))
            .await;
        let text = self.destination.console.text();
        assert_eq!(ticks(&text)?.len(), ticks_before);
        anyhow::ensure!(!text.contains("load error"), "the guest saw old memory");
        Ok(())
    }

    /// The VM ran on the destination, so the source must never run it. The source rejects
    /// this if it knows that the VM ran.
    async fn check_source_waits(&self, id: &str) -> anyhow::Result<()> {
        let source = &self.source.vmm;
        let events = source.events_until(id, Event::TransferEnded).await?;
        let knows = events.iter().any(|e| e.kind() == Event::PeerBlackoutEnded);
        let status = source.status(id).await?;
        let error = status.error.clone().context("no error")?;
        tracing::info!(knows, error = describe_error(&error), "the source waits");
        anyhow::ensure!(status.phase() == Phase::AwaitingFinalize, "{status:?}");
        if knows {
            anyhow::ensure!(error.reason() == Reason::PagesLost, "{status:?}");
            let actions = status.allowed_actions().collect::<Vec<_>>();
            anyhow::ensure!(actions == [Action::Stop], "{status:?}");
            let resume = source.finalize(id, Action::Resume).await;
            check_rejected(resume, Reason::ActionNotAccepted, &["action"])?;
        } else {
            anyhow::ensure!(error.reason() == Reason::ConnectionLost, "{status:?}");
            let last = error.items.last().context("no item")?;
            anyhow::ensure!(last.name == "destination", "{status:?}");
        }
        source.finalize(id, Action::Stop).await?;
        Ok(())
    }
}

// ----- Success -----

/// The guest moves several times.
async fn post_copy_of_busy_vm(lab: Lab) -> anyhow::Result<()> {
    let mut lab = lab.with_post_copy().await?;
    let checksum = lab.checksum(&lab.source).await?;
    let mut history = String::new();
    for _ in 0..4 {
        let memory = lab.move_with_post_copy().await?;
        // The source knew all pages that the restore needs.
        assert_eq!(memory.requested_pages_in_blackout, 0);
        assert_eq!(lab.checksum(&lab.destination).await?, checksum);
        history += &lab.source.console.text();
        lab.swap();
    }
    check_counter(&(history + &lab.source.console.text()))?;
    lab.quit().await
}

lab_test!(migration_post_copy, Protocol::Grpc, &[]);
async fn migration_post_copy(lab: Lab) -> anyhow::Result<()> {
    post_copy_of_busy_vm(lab).await
}

lab_test!(
    migration_post_copy_multi_process,
    Protocol::Ttrpc,
    MULTI_PROCESS
);
async fn migration_post_copy_multi_process(lab: Lab) -> anyhow::Result<()> {
    post_copy_of_busy_vm(lab).await
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_post_copy_sandbox,
    Protocol::Grpc,
    &["--multi-process", "--sandbox"]
);
/// The VM worker cannot open the device for missing memory. It gets it from the main
/// process.
#[cfg(target_os = "linux")]
async fn migration_post_copy_sandbox(lab: Lab) -> anyhow::Result<()> {
    post_copy_of_busy_vm(lab).await
}

lab_test!(
    migration_post_copy_restore_pages,
    Protocol::Grpc,
    MULTI_PROCESS,
    ALL_PAGES
);
/// All memory is missing, except for the pages that the source knows. If the restore
/// accessed another one, it would have to wait for it.
async fn migration_post_copy_restore_pages(lab: Lab) -> anyhow::Result<()> {
    let mut lab = lab.with_post_copy().await?;
    for _ in 0..2 {
        let memory = lab.move_with_post_copy().await?;
        assert!(memory.initial_missing_pages > PAGES - 500, "{memory:?}");
        assert_eq!(memory.requested_pages_in_blackout, 0, "see the log");
        assert!(memory.requested_pages != 0, "{memory:?}");
        lab.swap();
    }
    lab.quit().await
}

lab_test!(
    migration_post_copy_slow_restore,
    Protocol::Grpc,
    MULTI_PROCESS,
    "all_pages_missing,no_restore_pages"
);
/// The source does not send the pages for the restore. The restore then waits for them,
/// and is still correct.
async fn migration_post_copy_slow_restore(lab: Lab) -> anyhow::Result<()> {
    let mut lab = lab.with_post_copy().await?;
    for _ in 0..2 {
        let memory = lab.move_with_post_copy().await?;
        assert_eq!(memory.initial_missing_pages, PAGES);
        // On other systems, the restore does not need the memory of this guest.
        if cfg!(target_os = "linux") {
            assert!(memory.requested_pages_in_blackout != 0, "{memory:?}");
        }
        lab.swap();
    }
    lab.quit().await
}

lab_test!(
    migration_post_copy_repeated_pages,
    Protocol::Grpc,
    MULTI_PROCESS,
    "all_pages_missing,repeated_pages"
);
/// The second copy of a page must not replace what the guest has written since.
async fn migration_post_copy_repeated_pages(lab: Lab) -> anyhow::Result<()> {
    let mut lab = lab.with_post_copy().await?;
    let checksum = lab.checksum(&lab.source).await?;
    for _ in 0..2 {
        lab.move_with_post_copy().await?;
        assert_eq!(lab.checksum(&lab.destination).await?, checksum);
        lab.swap();
    }
    lab.quit().await
}

lab_test!(
    migration_post_copy_cannot_end,
    Protocol::Grpc,
    MULTI_PROCESS,
    ALL_PAGES
);
/// After the guest runs on the destination, both nodes only complete the transfer.
async fn migration_post_copy_cannot_end(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_post_copy().await?;
    let resumed = lab.run_with_missing_pages(async |relay| {
        for node in [&lab.source, &lab.destination] {
            check_rejected(node.vmm.cancel(ID).await, Reason::TransferCompleted, &[])?;
            let stop = node.vmm.finalize(ID, Action::Stop).await;
            check_rejected(stop, Reason::ActionNotAccepted, &["action"])?;
        }
        let teardown = lab.source.vmm.teardown_vm().await;
        check_rejected(teardown, Reason::ActionNotAccepted, &["TeardownVM"])?;
        relay.proceed();
        Ok(())
    });
    resumed.await??;
    lab.check_moved().await?;
    lab.check_load(&lab.destination).await?;
    lab.source
        .vmm
        .events_until(ID, Event::TransferEnded)
        .await?;
    lab.source.vmm.finalize(ID, Action::Stop).await?;
    lab.check_post_copy(&lab.destination, ID).await?;
    lab.quit().await
}

lab_test!(
    migration_post_copy_guest_resets,
    Protocol::Grpc,
    MULTI_PROCESS,
    ALL_PAGES
);
/// The reset takes effect when the memory is complete.
async fn migration_post_copy_guest_resets(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_post_copy().await?;
    let resumed = lab.run_with_missing_pages(async |relay| {
        // The guest needs memory for the reset.
        relay.slow_down();
        lab.destination.console.command("reset")?;
        lab.destination
            .vmm
            .events_until(ID, Event::TransferEnded)
            .await?;
        relay.proceed();
        Ok(())
    });
    resumed.await??;
    lab.check_post_copy(&lab.destination, ID).await?;
    let console = &lab.destination.console;
    lab.poll("the guest boots again", || {
        Ok(console.text().contains("guest ready").then_some(()))
    })
    .await?;
    lab.wait_for_ticks(&lab.destination, 10).await?;
    lab.quit().await
}

// ----- No post-copy -----

/// Runs a test of the other module after the nodes have agreed on post-copy. The VM of the
/// destination then cannot use its memory until the end of the passes.
macro_rules! pass_test {
    ($name:ident, $test:ident) => {
        lab_test!($name, Protocol::Grpc, MULTI_PROCESS);
        async fn $name(mut lab: Lab) -> anyhow::Result<()> {
            lab.allow_post_copy = true;
            passes::$test(lab).await
        }
    };
}

pass_test!(migration_post_copy_paused_vm, migration_of_paused_vm);
pass_test!(
    migration_post_copy_cancelled_on_source,
    migration_pass_cancelled_on_source
);
pass_test!(
    migration_post_copy_cancelled_on_destination,
    migration_pass_cancelled_on_destination
);
pass_test!(
    migration_post_copy_guest_resets_in_pass,
    migration_guest_resets_in_pass
);
pass_test!(
    migration_post_copy_pass_loses_connection,
    migration_pass_loses_connection
);
pass_test!(
    migration_post_copy_pass_is_silent,
    migration_pass_connection_is_silent
);
pass_test!(
    migration_post_copy_destination_terminates_in_pass,
    migration_pass_destination_terminates
);
pass_test!(
    migration_post_copy_source_is_removed,
    migration_pass_source_is_removed
);
pass_test!(
    migration_post_copy_returns_after_transfer,
    migration_returns_to_source_after_passes
);

lab_test!(migration_post_copy_forced, Protocol::Grpc, MULTI_PROCESS);
/// The target is reached, so the source only uses post-copy if the client forces it.
async fn migration_post_copy_forced(lab: Lab) -> anyhow::Result<()> {
    const FORCED: &[&str] = &[
        "--not-ready",
        "post-copy",
        "--max-passes",
        "1",
        "--target-ms",
        "60000",
        "--force-post-copy",
    ];
    let mut lab = lab.with_post_copy().await?;
    lab.client_options = &FORCED[..FORCED.len() - 1];
    let verdicts = lab.run_clients(async |relay| {
        relay.proceed();
        Ok(())
    });
    assert_eq!(verdicts.await?, [Verdict::Done; 2]);
    for node in [&lab.source, &lab.destination] {
        let status = node.vmm.properties().await?.migration;
        assert_eq!(status.context("no migration")?.post_copy, None);
    }
    lab.check_load(&lab.destination).await?;
    lab.swap();
    lab.client_options = FORCED;
    lab.move_with_post_copy().await?;
    lab.quit().await
}

lab_test!(
    migration_post_copy_takes_too_long,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// The client limits the time in which a failure loses the guest.
async fn migration_post_copy_takes_too_long(lab: Lab) -> anyhow::Result<()> {
    let mut lab = lab.with_post_copy().await?;
    lab.readiness().max_post_copy_ms = Some(1);
    lab.start_both().await?;
    for node in [&lab.source, &lab.destination] {
        node.vmm.events_until(ID, Event::Ended).await?;
        let status = node.vmm.status(ID).await?;
        let error = status.error.clone().context("no error")?;
        assert_eq!(error.reason(), Reason::NotConverged, "{status:?}");
        assert_eq!(status.post_copy, None);
    }
    lab.check_stayed().await?;
    lab.check_load(&lab.source).await?;
    lab.quit().await
}

lab_test!(
    migration_post_copy_is_not_allowed,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// Only the source wants to use post-copy.
async fn migration_post_copy_is_not_allowed(lab: Lab) -> anyhow::Result<()> {
    let mut lab = lab.with_post_copy().await?;
    lab.allow_post_copy = false;
    lab.start_both().await?;
    for node in [&lab.source, &lab.destination] {
        let items = &["destination.allow_post_copy"];
        let (result, reason) = (Outcome::Failed, Reason::Incompatible);
        node.check_failed(result, reason, MigrationNode::Destination, items)
            .await?;
    }
    lab.check_stayed().await?;
    lab.quit().await
}

// ----- Failures -----

lab_test!(
    migration_post_copy_returns_to_source,
    Protocol::Grpc,
    MULTI_PROCESS,
    ALL_PAGES
);
/// The connections fail before the guest runs on the destination. It is not lost.
async fn migration_post_copy_returns_to_source(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_post_copy().await?;
    lab.create_destination().await?;
    let connections = lab.connect(true).await?;
    let relay = connections.relay.context("no relay")?;
    relay.slow_down();
    let timeouts = Timeouts::default();
    lab.start(&lab.destination, connections.destination, timeouts)
        .await?;
    lab.start(&lab.source, connections.source, timeouts).await?;
    let (source, destination) = (&lab.source.vmm, &lab.destination.vmm);
    destination
        .events_until(ID, Event::OwnershipTransferReady)
        .await?;
    relay.disconnect();
    destination.events_until(ID, Event::Ended).await?;
    source.events_until(ID, Event::TransferEnded).await?;
    for node in [source, destination] {
        let status = node.status(ID).await?;
        let error = status.error.clone().context("no error")?;
        assert_eq!(error.reason(), Reason::ConnectionLost, "{status:?}");
        assert!(!status.vm_has_run, "{status:?}");
    }
    lab.return_to_source().await?;
    lab.check_stayed().await?;
    lab.check_load(&lab.source).await?;
    lab.quit().await
}

lab_test!(
    migration_post_copy_loses_connection,
    Protocol::Grpc,
    MULTI_PROCESS,
    ALL_PAGES
);
async fn migration_post_copy_loses_connection(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_post_copy().await?;
    let resumed = lab.run_with_missing_pages(async |relay| {
        relay.disconnect();
        Ok(())
    });
    lab.check_lost(ID, resumed.await?).await?;
    // The process can be the destination of another VM.
    lab.create_destination().await?;
    lab.quit().await
}

lab_test!(
    migration_post_copy_client_reports_the_loss,
    Protocol::Grpc,
    MULTI_PROCESS,
    ALL_PAGES
);
/// Both clients learn that the guest is lost, and leave nothing behind.
async fn migration_post_copy_client_reports_the_loss(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_post_copy().await?;
    let verdicts = lab.run_clients(async |relay| {
        relay.slow_down();
        let destination = &lab.destination.vmm;
        let status = destination.properties().await?.migration;
        let id = status.context("no migration")?.migration_id;
        destination.events_until(&id, Event::BlackoutEnded).await?;
        relay.disconnect_after(1);
        Ok(())
    });
    assert_eq!(verdicts.await?, [Verdict::Lost; 2]);
    for node in [&lab.source, &lab.destination] {
        let state = node.vm_state().await?;
        assert_eq!(state, vmservice::VmState::Uninitialized);
    }
    lab.quit().await
}

lab_test!(
    migration_post_copy_connection_is_silent,
    Protocol::Grpc,
    &[],
    ALL_PAGES
);
/// The connections stay open, but nothing arrives any more. Without a separate process,
/// everything that waits for missing pages must end before the next VM.
async fn migration_post_copy_connection_is_silent(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_post_copy().await?;
    let resumed = lab.run_with_missing_pages(async |relay| {
        // The guest and its devices wait.
        PolledTimer::new(&lab.driver)
            .sleep(Duration::from_secs(2))
            .await;
        relay.disconnect();
        Ok(())
    });
    lab.check_lost(ID, resumed.await?).await?;
    lab.quit().await
}

lab_test!(
    migration_post_copy_source_terminates,
    Protocol::Grpc,
    MULTI_PROCESS,
    ALL_PAGES
);
async fn migration_post_copy_source_terminates(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_post_copy().await?;
    let resumed = lab.run_with_missing_pages(async |relay| {
        lab.source.terminate_worker()?;
        relay.proceed();
        Ok(())
    });
    let error = resumed.await?.unwrap_err();
    let reason = error.error.as_ref().context("no reason")?.reason();
    anyhow::ensure!(reason == Reason::PagesLost, "{error}");
    let destination = &lab.destination.vmm;
    destination.events_until(ID, Event::Ended).await?;
    assert!(destination.status(ID).await?.vm_has_run);
    lab.quit().await
}

lab_test!(
    migration_post_copy_destination_terminates,
    Protocol::Grpc,
    MULTI_PROCESS,
    ALL_PAGES
);
async fn migration_post_copy_destination_terminates(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_post_copy().await?;
    let resumed = lab.run_with_missing_pages(async |relay| {
        lab.destination.terminate_worker()?;
        relay.proceed();
        Ok(())
    });
    let error = resumed.await?.unwrap_err();
    let reason = error.error.as_ref().context("no reason")?.reason();
    anyhow::ensure!(reason == Reason::WorkerTerminated, "{error}");
    assert!(lab.destination.vmm.status(ID).await?.vm_has_run);
    lab.check_source_waits(ID).await?;
    lab.quit().await
}

lab_test!(
    migration_post_copy_destination_is_removed,
    Protocol::Grpc,
    MULTI_PROCESS,
    ALL_PAGES
);
/// The client ends the guest while pages are missing.
async fn migration_post_copy_destination_is_removed(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_post_copy().await?;
    let resumed = lab.run_with_missing_pages(async |relay| {
        relay.slow_down();
        lab.destination.vmm.teardown_vm().await?;
        Ok(())
    });
    resumed.await?.unwrap_err();
    lab.check_source_waits(ID).await?;
    lab.quit().await
}

lab_test!(
    migration_post_copy_fails_at_any_time,
    Protocol::Grpc,
    MULTI_PROCESS,
    ALL_PAGES
);
/// The connections fail after a different number of bytes each time. Afterwards, exactly
/// one node can run the guest, or it is lost.
async fn migration_post_copy_fails_at_any_time(lab: Lab) -> anyhow::Result<()> {
    let mut lab = lab.with_post_copy().await?;
    // The first pass has almost the size of the memory, and the missing pages, too.
    let first_pass = MEMORY_MB << 20;
    let mut results = [0; 3];
    for (step, behind) in [0, 2, 4, 8, 64, 1024].into_iter().enumerate() {
        let id = &*format!("{ID}-{step}");
        lab.create_destination().await?;
        let connections = lab.connect(true).await?;
        let relay = connections.relay.context("no relay")?;
        relay.stall_after(first_pass + (behind << 20));
        let timeouts = Timeouts::default();
        lab.start_as(id, &lab.destination, connections.destination, timeouts)
            .await?;
        lab.start_as(id, &lab.source, connections.source, timeouts)
            .await?;
        let (source, destination) = (&lab.source.vmm, &lab.destination.vmm);
        let resume = async { Ok(destination.finalize(id, Action::Resume).await) };
        let disconnect = async {
            let stalled = lab.wait_until_stalled(&relay).fuse();
            let ended = destination.events_until(id, Event::TransferEnded).fuse();
            futures::select_biased! {
                stalled = std::pin::pin!(stalled) => stalled?,
                ended = std::pin::pin!(ended) => drop(ended?),
            }
            relay.disconnect();
            anyhow::Ok(())
        };
        let (resumed, ()) = futures::future::try_join(resume, disconnect).await?;
        source.events_until(id, Event::TransferEnded).await?;
        if resumed.is_err() {
            // Before the end, the status can be too pessimistic.
            destination.events_until(id, Event::Ended).await?;
        }
        let status = destination.status(id).await?;
        tracing::info!(step, ?resumed, ?status, "disconnected");
        match (resumed, status.vm_has_run) {
            (Ok(()), _) => {
                results[0] += 1;
                lab.check_load(&lab.destination).await?;
                source.finalize(id, Action::Stop).await?;
                lab.swap();
            }
            (Err(_), false) => {
                results[1] += 1;
                if source.status(id).await?.phase() == Phase::AwaitingFinalize {
                    source.finalize(id, Action::Resume).await?;
                }
                source.events_until(id, Event::Ended).await?;
                lab.check_load(&lab.source).await?;
            }
            (error, true) => {
                results[2] += 1;
                lab.check_lost(id, error).await?;
                lab.boot().await?;
                lab.start_load().await?;
            }
        }
    }
    tracing::info!(?results, "moved, stayed, lost");
    assert!(results.iter().all(|&count| count != 0), "{results:?}");
    lab.quit().await
}

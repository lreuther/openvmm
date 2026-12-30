// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests what the nodes report about an attempt.

use super::simulation::ResourceOperation;
use super::simulation::Storage;
use super::simulation::resource_name;
use super::*;
use crate::clock::CLOCK_REQUESTS;
use crate::protocol::ClockRequest;
use test_with_tracing::test;

const DELAY: Duration = Duration::from_millis(50);

/// A VM whose blackout has a minimum duration.
fn slow_vm() -> VmBuilder {
    VmBuilder::default().with(1, Operation::Save, Behavior::Delay(DELAY))
}

/// Both nodes of these tests have the same clock.
fn check_blackout(time: BlackoutTime, elapsed: Duration) {
    let BlackoutTime {
        duration_us,
        uncertainty_us,
    } = time;
    assert!(duration_us + uncertainty_us >= DELAY.as_micros() as u64);
    assert!(duration_us <= elapsed.as_micros() as u64 + uncertainty_us);
}

#[async_test]
async fn both_nodes_know_the_blackout_time() {
    let start = Instant::now();
    let mut nodes = Nodes::start(&slow_vm());
    nodes.destination.resume().await.unwrap();
    let elapsed = start.elapsed();
    nodes.destination.events().await;
    nodes.source.transfer().await;
    let next = nodes.source.events.next().await;
    assert_eq!(next, Some(PeerBlackoutEnded { time: None }));
    let time = nodes.destination.blackout.lock().unwrap();
    assert_eq!(*nodes.source.blackout.lock(), Some(time));
    check_blackout(time, elapsed);
}

/// The source does not need the clock of the destination.
#[async_test]
async fn source_knows_its_own_blackout_time() {
    let start = Instant::now();
    let mut nodes = Nodes::start(&slow_vm());
    nodes.source.transfer().await;
    nodes.destination.transfer().await;
    drop(nodes.destination.owner.take());
    nodes.source.resume().await.unwrap();
    let elapsed = start.elapsed();
    nodes.source.events().await;
    let time = nodes.source.blackout.lock().unwrap();
    assert_eq!(time.uncertainty_us, 0);
    check_blackout(time, elapsed);
}

#[derive(Clone, Default)]
pub struct Log(Arc<Mutex<Vec<u8>>>);

impl Log {
    /// Everything that `run` starts writes its warnings to this log.
    pub fn capture<T>(&self, run: impl FnOnce() -> T) -> T {
        let log = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || log.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, run)
    }

    /// Returns the lines that contain `text`.
    pub fn lines(&self, text: &str) -> Vec<String> {
        let log = String::from_utf8(self.0.lock().clone()).unwrap();
        let lines = log.lines().filter(|line| line.contains(text));
        lines.map(String::from).collect()
    }
}

impl std::io::Write for Log {
    fn write(&mut self, text: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend(text);
        Ok(text.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Runs an attempt, and returns the warnings about its blackout.
async fn blackout_warnings(limit: Duration, returns: bool) -> Vec<String> {
    let log = Log::default();
    let vm = slow_vm();
    let mut nodes = log.capture(|| {
        Nodes::start_with(&vm, &vm, |source, _| {
            source.readiness.blackout_warning = limit;
        })
    });
    if returns {
        nodes.source.transfer().await;
        nodes.destination.transfer().await;
        drop(nodes.destination.owner.take());
        nodes.source.resume().await.unwrap();
    } else {
        nodes.destination.resume().await.unwrap();
        nodes.source.transfer().await;
        let next = nodes.source.events.next().await;
        assert_eq!(next, Some(PeerBlackoutEnded { time: None }));
    }
    log.lines("the VM did not run for a long time")
}

/// The source defines the limit. Each node names its own operations.
#[async_test]
async fn long_blackout_causes_a_warning() {
    let warnings = blackout_warnings(DELAY / 2, false).await;
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    for operation in ["save unit 1 ", "receive the state of unit 1 "] {
        let warnings = warnings.iter().filter(|line| line.contains(operation));
        assert_eq!(warnings.count(), 1, "{operation}");
    }

    let warnings = blackout_warnings(DELAY / 2, true).await;
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains("save unit 1 "), "{warnings:?}");

    for returns in [false, true] {
        let warnings = blackout_warnings(DELAY * 1000, returns).await;
        assert!(warnings.is_empty(), "{warnings:?}");
    }
}

/// Something that needs much time.
enum Slow {
    Nothing,
    Unit(Operation),
    Resource(ResourceOperation),
}

/// Only the log shows that a local operation needs much time.
#[async_test]
async fn slow_operations_only_cause_warnings() {
    use Role::*;
    let results = futures::future::join_all([
        slow_migration(Source, Slow::Nothing, ""),
        slow_migration(Source, Slow::Unit(Operation::Stop), "stop"),
        slow_migration(Source, Slow::Unit(Operation::Save), "save"),
        slow_migration(
            Source,
            Slow::Resource(ResourceOperation::Complete),
            "finish the I/O of",
        ),
        slow_migration(Source, Slow::Resource(ResourceOperation::Release), "close"),
        slow_migration(Destination, Slow::Unit(Operation::Restore), "restore"),
        slow_migration(
            Destination,
            Slow::Resource(ResourceOperation::Acquire),
            "open",
        ),
        slow_migration(Destination, Slow::Unit(Operation::Start), "start"),
    ]);
    let events = results.await;
    assert!(events.iter().all(|e| *e == events[0]), "{events:?}");
}

/// Moves a VM. Checks the warnings about the slow operation of a node, and returns the events of
/// both nodes.
async fn slow_migration(role: Role, slow: Slow, operation: &str) -> Vec<MigrationEventKind> {
    // This also limits what the other node does.
    const WARNING: Duration = Duration::from_millis(600);
    let healthy = VmBuilder {
        storage: Storage::new(1),
        ..Default::default()
    };
    // Between the second and the third warning.
    let delay = Behavior::Delay(3 * WARNING);
    let mut vm = healthy.clone();
    let mut part = unit_name(2);
    match slow {
        Slow::Nothing => {}
        Slow::Unit(operation) => vm = vm.with(2, operation, delay),
        Slow::Resource(operation) => {
            vm.resource_behaviors.push((role, 0, operation, delay));
            part = resource_name(0);
        }
    }
    let (source, destination) = match role {
        Role::Source => (&vm, &healthy),
        Role::Destination => (&healthy, &vm),
    };
    let log = Log::default();
    let mut nodes = log.capture(|| {
        Nodes::start_with(source, destination, |source, destination| {
            let request = match role {
                Role::Source => source,
                Role::Destination => destination,
            };
            request.step_timeout = Some(WARNING);
        })
    });
    nodes.destination.resume().await.unwrap();
    assert_eq!(nodes.destination.returned().await, Some(true));
    let mut events = nodes.source.transfer().await;
    // The memory can arrive before or after this.
    events.retain(|event| *event != OwnershipTransferReady);
    events.extend(nodes.destination.events().await);
    // This follows each second.
    events.retain(|event| *event != Progress);
    if !operation.is_empty() {
        let text = format!("operation=\"{operation}\" name=\"{part}\"");
        let count = |message| {
            let lines = log.lines(message);
            lines.iter().filter(|line| line.contains(&text)).count()
        };
        assert_eq!(count("an operation needs much time"), 2, "{operation}");
        assert_eq!(count("a slow operation has ended"), 1, "{operation}");
    }
    events
}

/// The other node cannot keep this one busy with questions.
#[async_test]
async fn source_answers_a_limited_number_of_clock_requests() {
    // The source sends no other message while a unit stops.
    let vm = VmBuilder::default().with(0, Operation::Stop, Behavior::Block(Default::default()));
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    let (_source, peer) = start_one(&driver, Role::Source, &vm, |_| {});
    let mut peer = Peer::connect(peer.start, vm.memory().guest_memory().clone()).await;
    let _data = set_up_as_destination(&peer.session, &mut peer.channels).await;
    for number in 0..CLOCK_REQUESTS + 1 {
        let request = ControlMessage::ClockRequest(ClockRequest { number });
        let _ = send(&peer.session, &peer.channels, request).await;
        let reply = receive(
            &peer.session,
            &mut peer.channels,
            MessageType::CLOCK_COMPARISON_REPLY,
        )
        .await;
        match (number < CLOCK_REQUESTS, reply) {
            (true, Ok(ControlMessage::ClockReply(reply))) => assert_eq!(reply.number, number),
            (false, Err(error)) => {
                assert_eq!(error.reason, MigrationErrorReason::ProtocolViolation);
                let item = Item::new("vm/control", "unexpected message: CLOCK_COMPARISON_REQUEST");
                assert_eq!(error.items, [item]);
            }
            (_, reply) => panic!("unexpected result for request {number}: {reply:?}"),
        }
    }
}

/// A unit must not change the memory after it was sent. Only the checksums can
/// find this.
#[async_test]
async fn checksums_find_a_late_change() {
    for (verify, changes) in [(true, false), (false, true), (true, true)] {
        let healthy = large_vm();
        // The second range starts in the middle of a large page.
        let start = RAM / 2 + GAP;
        let gate = Arc::new(Gate::default());
        let mut source = healthy
            .clone()
            .with(1, Operation::Save, Behavior::Block(gate.clone()));
        if changes {
            source = source.with(1, Operation::Save, Behavior::Write(start + 4096));
        }
        let mut nodes = Nodes::start_with(&source, &healthy, |source, _| {
            source.verify_memory_checksums = verify;
        });
        while nodes.source.events.next().await.unwrap() != FirstMemoryPassDone {}
        gate.open();
        let result = nodes.destination.transfer().await;
        let Some(TransferEnded(TransferResult::Ended(error))) = result.last() else {
            assert!(!(verify && changes), "the change was not found");
            continue;
        };
        assert!(verify && changes, "{error}");
        assert_eq!(error.message, "the guest memory of the nodes is different");
        let range = MemoryRange::new(start..start + GAP);
        assert_eq!(error.items.len(), 1);
        assert_eq!(error.items[0].name, range.to_string());
        assert_eq!(nodes.source.error().await, *error);
    }
}

/// Waits until the inspection of a node contains all texts.
async fn wait_for_inspection(driver: &DefaultDriver, node: &Node, texts: &[&str]) {
    let start = Instant::now();
    loop {
        let result = node.inspect().await;
        let missing = texts.iter().find(|&&text| !result.contains(text));
        let Some(missing) = missing else { break };
        let elapsed = start.elapsed();
        assert!(elapsed < DELAY * 100, "{missing} is missing: {result}");
        PolledTimer::new(driver)
            .sleep(Duration::from_millis(1))
            .await;
    }
}

/// The client can see what an attempt waits for.
#[async_test]
async fn attempt_can_be_inspected(driver: DefaultDriver) {
    let gate = Arc::new(Gate::default());
    let vm = VmBuilder::default().with(1, Operation::Save, Behavior::Block(gate.clone()));
    let nodes = Nodes::start(&vm);
    let source = [
        "state: Blackout",
        "unit 0: \"waits until all units are saved\"",
        "unit 1: \"save\"",
        "\"stop unit 2\"",
    ];
    wait_for_inspection(&driver, &nodes.source, &source).await;
    let destination = [
        "state: Transfer",
        "unit 0: \"waits for the source\"",
        "unit 1: \"receives its state\"",
    ];
    wait_for_inspection(&driver, &nodes.destination, &destination).await;
    gate.open();
    nodes.destination.resume().await.unwrap();
}

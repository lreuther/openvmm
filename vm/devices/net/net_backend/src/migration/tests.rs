// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use super::*;
use crate::BufferAccess;
use crate::EndpointAction;
use crate::Queue;
use crate::QueueConfig;
use crate::RssConfig;
use crate::RxId;
use crate::RxMetadata;
use crate::TxError;
use crate::TxId;
use crate::TxMetadata;
use crate::TxSegment;
use crate::TxSegmentType;
use crate::tests::Bufs;
use futures::FutureExt;
use guestmem::GuestMemory;
use inspect::InspectMut;
use pal_async::DefaultDriver;
use pal_async::async_test;
use parking_lot::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Instant;
use test_with_tracing::test;
use vmcore::migration::BorrowedResource;
use vmcore::migration::MigrationNode;
use vmcore::vm_task::SingleDriverBackend;
use vmcore::vm_task::VmTaskDriverSource;

/// A port of a network, which only one endpoint can use.
#[derive(Default)]
struct Port {
    /// The number of endpoints and queues that use the port.
    users: AtomicU32,
    queues: AtomicU32,
    sent: Mutex<Vec<Vec<u8>>>,
    host_frames: Mutex<Vec<(Instant, Vec<u8>)>>,
    /// Somebody has replaced the port.
    without_offloads: AtomicBool,
}

struct PortEndpoint(Arc<Port>);

struct PortQueue {
    port: Arc<Port>,
    free: Vec<RxId>,
}

impl PortEndpoint {
    fn open(port: &Arc<Port>) -> Box<dyn Endpoint> {
        assert_eq!(port.users.fetch_add(1, Ordering::SeqCst), 0, "in use");
        Box::new(Self(port.clone()))
    }
}

impl Drop for PortEndpoint {
    fn drop(&mut self) {
        self.0.users.fetch_sub(1, Ordering::SeqCst);
    }
}

impl InspectMut for PortEndpoint {
    fn inspect_mut(&mut self, req: inspect::Request<'_>) {
        req.value("open");
    }
}

#[async_trait]
impl Endpoint for PortEndpoint {
    fn endpoint_type(&self) -> &'static str {
        "port"
    }

    async fn get_queues(
        &mut self,
        config: Vec<QueueConfig>,
        _rss: Option<&RssConfig<'_>>,
        queues: &mut Vec<Box<dyn Queue>>,
    ) -> anyhow::Result<()> {
        for _ in config {
            self.0.queues.fetch_add(1, Ordering::SeqCst);
            queues.push(Box::new(PortQueue {
                port: self.0.clone(),
                free: Vec::new(),
            }));
        }
        Ok(())
    }

    async fn stop(&mut self) {
        // A backend can rely on this.
        assert_eq!(self.0.queues.load(Ordering::SeqCst), 0);
    }

    fn is_ordered(&self) -> bool {
        true
    }

    fn tx_offload_support(&self) -> TxOffloadSupport {
        TxOffloadSupport {
            tcp: !self.0.without_offloads.load(Ordering::SeqCst),
            ..Default::default()
        }
    }
}

impl Drop for PortQueue {
    fn drop(&mut self) {
        self.port.queues.fetch_sub(1, Ordering::SeqCst);
    }
}

impl InspectMut for PortQueue {
    fn inspect_mut(&mut self, req: inspect::Request<'_>) {
        req.value("open");
    }
}

impl Queue for PortQueue {
    fn poll_ready(&mut self, _: &mut Context<'_>, _: &mut dyn BufferAccess) -> Poll<()> {
        match self.free.is_empty() {
            true => Poll::Pending,
            false => Poll::Ready(()),
        }
    }

    fn rx_avail(&mut self, _: &mut dyn BufferAccess, done: &[RxId]) {
        self.free.extend(done);
    }

    fn rx_poll(
        &mut self,
        pool: &mut dyn BufferAccess,
        packets: &mut [RxId],
    ) -> anyhow::Result<usize> {
        let Some(id) = self.free.pop() else {
            return Ok(0);
        };
        pool.write_packet(id, &RxMetadata::default(), &[]);
        packets[0] = id;
        Ok(1)
    }

    fn tx_avail(
        &mut self,
        pool: &mut dyn BufferAccess,
        mut segments: &[TxSegment],
    ) -> anyhow::Result<(bool, usize)> {
        let count = segments.len();
        while !segments.is_empty() {
            let packet = crate::linearize(pool, &mut segments)?;
            self.port.sent.lock().push(packet);
        }
        Ok((true, count))
    }

    fn tx_poll(&mut self, _: &mut dyn BufferAccess, _: &mut [TxId]) -> Result<usize, TxError> {
        Ok(0)
    }

    fn send_host_frame(&mut self, frame: &[u8]) -> anyhow::Result<()> {
        let mut frames = self.port.host_frames.lock();
        frames.push((Instant::now(), frame.into()));
        Ok(())
    }
}

#[async_trait]
impl OpenEndpoint for Arc<Port> {
    async fn open(&self) -> anyhow::Result<Box<dyn Endpoint>> {
        Ok(PortEndpoint::open(self))
    }
}

const ADDRESS: MacAddress = MacAddress::new([0x00, 0x15, 0x5d, 1, 2, 3]);

/// An adapter of a VM, and a device that uses it.
struct Adapter {
    driver: DefaultDriver,
    port: Arc<Port>,
    endpoint: DisconnectableEndpoint,
    queues: Vec<Box<dyn Queue>>,
    resource: BorrowedResource,
    pool: Bufs,
}

impl Adapter {
    async fn new(driver: DefaultDriver, open: bool) -> Self {
        let port = Arc::new(Port::default());
        let resources = ExternalResources::default();
        let source = VmTaskDriverSource::new(SingleDriverBackend::new(driver.clone()));
        let migration = EndpointMigration {
            name: "net".into(),
            mac_address: ADDRESS,
            opener: Box::new(port.clone()),
            driver: source.simple(),
            resources: &resources,
        };
        let backend = PortEndpoint::open(&port);
        let endpoint = match open {
            true => DisconnectableEndpoint::new_movable(migration, backend),
            false => {
                let properties = EndpointProperties::new(&*backend);
                DisconnectableEndpoint::new_moving(migration, properties)
            }
        };
        Self {
            driver,
            port,
            endpoint,
            queues: Vec::new(),
            resource: resources.borrow_all().pop().unwrap(),
            pool: Bufs::new(GuestMemory::allocate(0x40000)),
        }
    }

    async fn restart_queues(&mut self) {
        self.queues.clear();
        self.endpoint.stop().await;
        let config = [(); 2].map(|()| QueueConfig {
            driver: Box::new(self.driver.clone()),
            enabled_rx_offloads: Default::default(),
        });
        let queues = self
            .endpoint
            .get_queues(config.into(), None, &mut self.queues);
        queues.await.unwrap();
        assert_eq!(self.queues.len(), 2);
    }

    /// Returns whether the backend asks for a restart of the queues.
    fn restart_required(&mut self) -> bool {
        let action = self.endpoint.wait_for_endpoint_action().now_or_never();
        assert!(matches!(
            action,
            None | Some(EndpointAction::RestartRequired)
        ));
        action.is_some()
    }

    /// Sends a packet and looks for a received one. Returns whether both reached the port.
    fn is_connected(&mut self) -> bool {
        self.port.sent.lock().clear();
        let queue = &mut self.queues[1];
        let segment = TxSegment {
            ty: TxSegmentType::Head(TxMetadata {
                segment_count: 1,
                len: 64,
                ..Default::default()
            }),
            gpa: 0,
            len: 64,
        };
        let sent = queue.tx_avail(&mut self.pool, &[segment]).unwrap();
        assert_eq!(sent, (true, 1), "the guest must be able to continue");
        queue.rx_avail(&mut self.pool, &[RxId(7)]);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let ready = queue.poll_ready(&mut cx, &mut self.pool).is_ready();
        let received = queue.rx_poll(&mut self.pool, &mut [RxId(0)]).unwrap();
        let sent = self.port.sent.lock().len();
        assert_eq!((ready as usize, received), (sent, sent));
        sent == 1
    }

    async fn release(&mut self) {
        self.resource.release_ownership().await;
        assert_eq!(self.port.users.load(Ordering::SeqCst), 0);
    }

    async fn acquire(&mut self) -> anyhow::Result<()> {
        let expected = ExpectedContent::AtLeast(Default::default());
        self.resource.acquire_ownership(&expected).await
    }

    async fn enter(&mut self, phase: MigrationPhase) {
        let (report, completion) = PhaseCompletionReport::new();
        self.resource.enter_migration_phase(phase, report).await;
        completion.wait().await.unwrap();
    }

    async fn sleep(&self, milliseconds: u64) {
        let mut timer = PolledTimer::new(&self.driver);
        timer.sleep(Duration::from_millis(milliseconds)).await;
    }
}

const RESUMED: MigrationPhase = MigrationPhase::VmResumed {
    node: MigrationNode::Destination,
};

/// The VM continues on the source after a failure. Its device still has its queues.
#[async_test]
async fn a_stopped_device_gets_its_network_back(driver: DefaultDriver) {
    let mut adapter = Adapter::new(driver, true).await;
    adapter.restart_queues().await;
    assert!(adapter.is_connected());
    for _ in 0..2 {
        adapter.release().await;
        assert!(!adapter.is_connected());
        assert!(!adapter.restart_required());

        adapter.acquire().await.unwrap();
        // `netvsp` collects all requests before it restarts its queues, so a second one would
        // never end.
        assert!(adapter.restart_required());
        assert!(!adapter.restart_required());
        adapter.restart_queues().await;
        assert!(adapter.is_connected());
    }
}

/// On the destination, the device starts only after the migration.
#[async_test]
async fn a_new_device_uses_the_network_later(driver: DefaultDriver) {
    let mut adapter = Adapter::new(driver, false).await;
    assert_eq!(adapter.port.users.load(Ordering::SeqCst), 0);
    assert!(adapter.endpoint.tx_offload_support().tcp);
    // The VM returns before its device has seen the backend.
    adapter.acquire().await.unwrap();
    adapter.release().await;
    adapter.acquire().await.unwrap();
    assert!(!adapter.restart_required(), "there is nothing to restart");
    adapter.restart_queues().await;
    assert!(adapter.is_connected());
}

/// The guest continues to use what it knows of the adapter.
#[async_test]
async fn another_network_is_not_accepted(driver: DefaultDriver) {
    let mut adapter = Adapter::new(driver, true).await;
    adapter.restart_queues().await;
    let expected = adapter.resource.read_properties().await.unwrap();
    adapter.release().await;
    adapter.port.without_offloads.store(true, Ordering::SeqCst);
    let error = adapter.acquire().await.unwrap_err();
    assert!(error.to_string().contains("transmit offloads"), "{error}");
    assert_eq!(adapter.port.users.load(Ordering::SeqCst), 0);
    assert_eq!(adapter.resource.read_properties().await.unwrap(), expected);

    adapter.port.without_offloads.store(false, Ordering::SeqCst);
    adapter.acquire().await.unwrap();
    assert!(adapter.restart_required());
}

#[async_test]
async fn the_host_announces_the_address(driver: DefaultDriver) {
    let mut adapter = Adapter::new(driver, false).await;
    adapter.acquire().await.unwrap();
    adapter.enter(RESUMED).await;
    adapter.enter(MigrationPhase::MigrationEnded).await;
    adapter.sleep(20).await;
    assert!(adapter.port.host_frames.lock().is_empty());

    // The guest uses the adapter only now.
    let start = Instant::now();
    adapter.restart_queues().await;
    while adapter.port.host_frames.lock().len() < 5 {
        adapter.sleep(5).await;
    }
    adapter.sleep(150).await;
    let frames = std::mem::take(&mut *adapter.port.host_frames.lock());
    assert_eq!(frames.len(), 5);
    for ((time, frame), earliest) in frames.iter().zip([0, 50, 150, 250, 350]) {
        let earliest = Duration::from_millis(earliest);
        assert!(time.duration_since(start) >= earliest, "{earliest:?}");
        // RFC 903, with the padding that Ethernet needs.
        let mut expected = b"\xff\xff\xff\xff\xff\xff\x00\x15\x5d\x01\x02\x03\x80\x35\
            \x00\x01\x08\x00\x06\x04\x00\x03\
            \x00\x15\x5d\x01\x02\x03\x00\x00\x00\x00\
            \x00\x15\x5d\x01\x02\x03\x00\x00\x00\x00"
            .to_vec();
        expected.resize(60, 0);
        assert_eq!(*frame, expected);
    }
}

/// The VM moves on before the end of the announcement. The frames would lead the network to the
/// wrong node.
#[async_test]
async fn a_closed_network_gets_no_announcement(driver: DefaultDriver) {
    let mut adapter = Adapter::new(driver, true).await;
    adapter.restart_queues().await;
    adapter.enter(RESUMED).await;
    while adapter.port.host_frames.lock().is_empty() {
        adapter.sleep(1).await;
    }
    adapter.release().await;
    let count = adapter.port.host_frames.lock().len();
    // The migration fails, and the VM has not started yet.
    adapter.acquire().await.unwrap();
    adapter.restart_queues().await;
    adapter.sleep(200).await;
    assert_eq!(adapter.port.host_frames.lock().len(), count);
}

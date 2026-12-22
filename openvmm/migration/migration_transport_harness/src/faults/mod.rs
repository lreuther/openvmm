// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Disturbs the transport at random points.
//!
//! Each round connects two nodes, starts a random workload that has no end, and
//! disturbs it. Then
//!
//! - both nodes must learn of the fault, unless it affects only a connection that
//!   carries no data,
//! - all operations must end,
//! - the instances must end, and
//! - after an abort, the exempt channels must still work.
//!
//! After the last round, the process must have as many threads and handles as
//! before.

mod proxy;
mod resources;

pub use resources::Resources;

use crate::ByteSize;
use crate::Distribution;
use crate::TransportOptions;
use crate::WorkloadKind;
use crate::WorkloadOptions;
use crate::memory::Random;
use crate::topology;
use crate::topology::BackendKind;
use crate::workload;
use anyhow::Context;
use futures::FutureExt;
use mesh::MeshPayload;
use mesh_process::Mesh;
use mesh_process::ProcessConfig;
use migration_transport::AbortReason;
use migration_transport::AbortScope;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::Message;
use migration_transport::ReceiveConfig;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::Signal;
use migration_transport::SignalReceiver;
use migration_transport::TransportInstance;
use migration_transport_defs::BackendHandle;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackFaults;
use pal_async::DefaultDriver;
use pal_async::DefaultPool;
use pal_async::driver::SpawnDriver;
use pal_async::task::Spawn;
use pal_async::timer::PolledTimer;
use proxy::Proxy;
use serde::Deserialize;
use serde::Serialize;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt;
use std::fmt::Display;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

/// The settings for the detection of failures, unless the user chooses others.
/// A round should not take long.
const PING_INTERVAL_MS: u64 = 100;
const TIMEOUT_MS: u64 = 500;

/// The time for operations that should end immediately. It is long, because
/// other processes can use the processors.
const END_TIMEOUT: Duration = Duration::from_secs(20);

/// The fault comes at most this long after the start of the workload.
const MAX_DELAY: Duration = Duration::from_millis(60);

/// The time between two checks whether a stalled connection carries data.
const USE_CHECK_INTERVAL: Duration = Duration::from_millis(5);

const MEMORY_SIZE: ByteSize = ByteSize(64 << 20);

/// The first rounds start threads that remain, and fill caches.
const WARMUP_ROUNDS: u64 = 5;

const RECOVERY_SIZE: u32 = 16;

/// How a round disturbs the transport.
#[derive(
    Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, clap::ValueEnum,
)]
#[serde(rename_all = "snake_case")]
pub enum FaultKind {
    /// A node aborts the transfer. This is not a failure.
    Abort,
    /// A connection is closed.
    ConnectionLoss,
    /// A connection transfers no more data. The other ones still work.
    StalledConnection,
    /// No connection transfers data.
    StalledPeer,
    /// The process of the destination ends. Only with two processes.
    PeerTermination,
}

impl Display for FaultKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(match self {
            Self::Abort => "abort",
            Self::ConnectionLoss => "lost connection",
            Self::StalledConnection => "stalled connection",
            Self::StalledPeer => "stalled peer",
            Self::PeerTermination => "terminated peer",
        })
    }
}

/// A duration on the command line, e.g. `90s` or `10m`.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
struct Seconds(u64);

impl std::str::FromStr for Seconds {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (number, factor) = [('s', 1), ('m', 60), ('h', 3600)]
            .into_iter()
            .find_map(|(unit, factor)| Some((s.strip_suffix(unit)?, factor)))
            .unwrap_or((s, 1));
        let number: u64 = number
            .parse()
            .with_context(|| format!("invalid duration {s:?}"))?;
        Ok(Self(number.checked_mul(factor).context("too long")?))
    }
}

/// The options of the workload "faults".
#[derive(Debug, Clone, Default, clap::Args)]
pub struct FaultOptions {
    /// How long to repeat the workload "faults", e.g. 90s, 10m or 2h. By
    /// default, it runs one round per pass
    #[clap(long)]
    duration: Option<Seconds>,

    /// How to disturb the transport. By default, each round chooses one
    #[clap(long, value_enum, value_delimiter = ',')]
    pub faults: Vec<FaultKind>,

    /// Selects the sequence of random decisions
    #[clap(long, default_value_t = 0)]
    pub seed: u64,

    /// Fail if a node detects a fault later than this
    #[clap(long)]
    pub detection_limit_ms: Option<u64>,
}

/// The result of the workload "faults".
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FaultReport {
    /// The options of the transport.
    pub transport: TransportOptions,
    /// The first value of the random decisions.
    pub seed: u64,
    /// The number of rounds with each fault.
    pub rounds: BTreeMap<FaultKind, u64>,
    /// How long it took until a node knew of the fault. A stalled connection has
    /// no effect before it carries data, so its time starts then.
    pub detection: BTreeMap<FaultKind, Distribution>,
    /// The number of rounds in which a connection stalled that carried no data.
    /// The transfer continued then.
    pub unused_connections: u64,
    /// The resources of the process after the first rounds, and at the end.
    /// `None` if the platform is not supported, or there were too few rounds.
    pub resources: Option<(Resources, Resources)>,
}

impl Display for FaultReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (kind, rounds) in &self.rounds {
            let times = self.detection.get(kind).copied().unwrap_or_default();
            writeln!(
                f,
                "{rounds:>6} x {kind:<18} known after: median {:.1} ms, 99% {:.1} ms, maximum {:.1} ms",
                times.p50 / 1e3,
                times.p99 / 1e3,
                times.max / 1e3,
            )?;
        }
        if self.unused_connections != 0 {
            writeln!(
                f,
                "{} stalled connections carried no data",
                self.unused_connections
            )?;
        }
        if let Some((start, end)) = &self.resources {
            // The allocator keeps free memory, so this alone is no leak.
            let memory = |resources: &Resources| resources.memory as f64 / 1e6;
            writeln!(
                f,
                "after {WARMUP_ROUNDS} rounds: {} threads, {} handles, {:.0} MB; \
                 at the end: {} threads, {} handles, {:.0} MB",
                start.threads,
                start.handles,
                memory(start),
                end.threads,
                end.handles,
                memory(end),
            )?;
        }
        Ok(())
    }
}

/// Fails if `future` does not end in time.
async fn within<T>(
    driver: &DefaultDriver,
    limit: Duration,
    what: &str,
    future: impl Future<Output = T>,
) -> anyhow::Result<T> {
    let mut timer = PolledTimer::new(driver);
    futures::select_biased! {
        result = std::pin::pin!(future.fuse()) => Ok(result),
        _ = timer.sleep(limit).fuse() => anyhow::bail!("{what} took longer than {limit:?}"),
    }
}

/// Disturbs the connections.
enum Injector {
    Memory(LoopbackFaults, LoopbackFaults),
    Tcp(Proxy),
}

impl Injector {
    fn close(&self, connection: u32) {
        match self {
            Self::Memory(a, _) => a.disconnect(connection),
            Self::Tcp(proxy) => proxy.close(connection as usize),
        }
    }

    fn stall(&self, connection: u32) {
        match self {
            Self::Memory(a, b) => {
                a.pause(connection);
                b.pause(connection);
            }
            Self::Tcp(proxy) => proxy.stall(connection as usize),
        }
    }
}

/// The channel that remains after an abort.
async fn open_recovery(instance: &TransportInstance) -> anyhow::Result<Channel> {
    let mut receive = ReceiveConfig::window(1, RECOVERY_SIZE);
    receive.response_buffers = Some(1);
    let config = ChannelConfig {
        receive,
        abort_scope: AbortScope::Exempt,
        ..Default::default()
    };
    instance
        .open_channel(&ChannelKey::new("recovery")?, config)
        .await
        .context("failed to open the recovery channel")
}

/// Exchanges messages in both directions, and closes the channel.
async fn use_recovery(channel: Channel) -> anyhow::Result<()> {
    const CONTENT: &[u8] = b"recovery";
    let (sender, mut receiver) = channel.split();
    let options = SendOptions::default();
    let send = async {
        let message = Message::new().copy(CONTENT);
        let response = sender.request(message, &options).await?;
        anyhow::ensure!(response.data() == CONTENT, "unexpected response");
        response.ack();
        sender.finish().await?;
        Ok(())
    };
    let receive = async {
        let request = receiver.recv().await?.context("the request is missing")?;
        let content = request.data().to_vec();
        request
            .respond(Message::new().copy(&content), &options)
            .await?;
        anyhow::ensure!(receiver.recv().await?.is_none(), "unexpected message");
        Ok(())
    };
    futures::try_join!(send, receive)?;
    Ok(())
}

/// Waits until a node knows that the instance failed.
async fn wait_for_failure(signals: &mut SignalReceiver) -> anyhow::Result<Instant> {
    loop {
        match signals.recv().await {
            Some(Signal::Failed { .. }) => return Ok(Instant::now()),
            Some(_) => {}
            None => anyhow::bail!("the instance ended without a failure"),
        }
    }
}

/// Logs the state of both nodes, to find out why they do not end.
fn log_state(nodes: &[Arc<TransportInstance>; 2]) {
    for (name, node) in ["source", "destination"].iter().zip(nodes) {
        let state = inspect::InspectionBuilder::new("")
            .inspect(&**node)
            .results();
        tracing::error!("state of the {name}: {state:#}");
    }
}

/// Returns whether a connection neither contains nor waits for data.
fn is_unused(nodes: &[Arc<TransportInstance>; 2], connection: u32) -> bool {
    let [a, b] = nodes
        .each_ref()
        .map(|node| node.stats().connections[connection as usize].counters);
    // The connection is stalled, so data in flight never arrives.
    a.frames_sent == b.frames_received
        && b.frames_sent == a.frames_received
        && !a.is_blocked
        && !b.is_blocked
}

struct Runner<'a> {
    driver: DefaultDriver,
    /// Each node has its own thread, like on two hosts.
    node_drivers: [DefaultDriver; 2],
    transport: TransportOptions,
    options: &'a FaultOptions,
    passes: u32,
    random: Random,
    rounds: BTreeMap<FaultKind, u64>,
    detection: BTreeMap<FaultKind, Vec<Duration>>,
    unused_connections: u64,
}

impl<'a> Runner<'a> {
    fn new(
        driver: DefaultDriver,
        transport: &TransportOptions,
        workload: &WorkloadOptions,
        options: &'a FaultOptions,
    ) -> Self {
        let mut transport = transport.clone();
        transport.ping_interval_ms.get_or_insert(PING_INTERVAL_MS);
        transport.liveness_ms.get_or_insert(TIMEOUT_MS);
        transport.progress_ms.get_or_insert(TIMEOUT_MS);
        Self {
            driver,
            node_drivers: ["harness-source", "harness-dest"]
                .map(|name| DefaultPool::spawn_on_thread(name).1),
            transport,
            options,
            passes: workload.passes,
            random: Random::new(options.seed),
            rounds: BTreeMap::new(),
            detection: BTreeMap::new(),
            unused_connections: 0,
        }
    }

    fn choose(&mut self, count: usize) -> usize {
        (self.random.next() % count as u64) as usize
    }

    /// Returns a workload that ends only because of the fault.
    fn choose_workload(&mut self) -> anyhow::Result<workload::Source> {
        let kinds = [
            WorkloadKind::Latency,
            WorkloadKind::State,
            WorkloadKind::Generations,
        ];
        let window = 1 << self.choose(5);
        workload::Source::new(&WorkloadOptions {
            workload: kinds[self.choose(kinds.len())],
            size: MEMORY_SIZE,
            passes: u32::MAX,
            generations: u32::MAX,
            message_size: ByteSize(8192 << self.choose(8)),
            window,
            channels: 1 + self.choose(3) as u32,
            discard: true,
            ..Default::default()
        })
    }

    async fn sleep_before_the_fault(&mut self) {
        let delay = self.random.next() % MAX_DELAY.as_micros() as u64;
        PolledTimer::new(&self.driver)
            .sleep(Duration::from_micros(delay))
            .await;
    }

    /// The time after which each node must have detected a fault. A sender first
    /// has to fill the buffers of a stalled connection.
    fn detection_timeout(&self) -> Duration {
        let detection = self.transport.failure_detection();
        (detection.liveness + detection.progress) * 2 + END_TIMEOUT
    }

    fn detected(&mut self, kind: FaultKind, time: Duration) -> anyhow::Result<()> {
        if let Some(limit) = self.options.detection_limit_ms {
            anyhow::ensure!(
                kind == FaultKind::Abort || time <= Duration::from_millis(limit),
                "a node detected the fault after {time:?}"
            );
        }
        self.detection.entry(kind).or_default().push(time);
        Ok(())
    }

    /// Runs rounds with `round` until the end. `kinds` are the possible faults.
    async fn run(
        mut self,
        kinds: &[FaultKind],
        mut round: impl AsyncFnMut(&mut Self, FaultKind) -> anyhow::Result<()>,
    ) -> anyhow::Result<FaultReport> {
        let kinds = if self.options.faults.is_empty() {
            kinds
        } else {
            for kind in &self.options.faults {
                anyhow::ensure!(
                    kinds.contains(kind),
                    "this topology does not support the fault \"{kind}\""
                );
            }
            &self.options.faults
        };
        let end = self
            .options
            .duration
            .map(|duration| Instant::now() + Duration::from_secs(duration.0));
        let mut start = None;
        for index in 0.. {
            let is_last = match end {
                Some(end) => Instant::now() >= end,
                None => index >= u64::from(self.passes),
            };
            if is_last {
                break;
            }
            if index == WARMUP_ROUNDS {
                start = Resources::now();
            }
            let kind = kinds[self.choose(kinds.len())];
            round(&mut self, kind)
                .await
                .with_context(|| format!("round {index} with the fault \"{kind}\" failed"))?;
            *self.rounds.entry(kind).or_default() += 1;
        }
        let resources = match start {
            Some(start) => {
                let end = start.wait_for_release(&self.driver, END_TIMEOUT).await?;
                Some((start, end))
            }
            None => None,
        };
        Ok(FaultReport {
            transport: self.transport,
            seed: self.options.seed,
            rounds: self.rounds,
            detection: self
                .detection
                .into_iter()
                .map(|(kind, times)| (kind, times.into()))
                .collect(),
            unused_connections: self.unused_connections,
            resources,
        })
    }

    /// Waits until both nodes know of the failure that was caused at `start`.
    /// Returns how long it took.
    ///
    /// If the connection `stalled` carries no data, the transfer continues. The
    /// function then closes the connection, and returns nothing. If it carries
    /// data later, the times start at that point.
    async fn wait_for_detection(
        &mut self,
        nodes: &[Arc<TransportInstance>; 2],
        signals: &mut [SignalReceiver; 2],
        injector: &Injector,
        stalled: Option<u32>,
        start: Instant,
    ) -> anyhow::Result<Vec<Duration>> {
        let settings = self.transport.failure_detection();
        let driver = self.driver.clone();
        let result = within(
            &driver,
            self.detection_timeout(),
            "the detection of the fault",
            async {
                let detection = signals.iter_mut().map(wait_for_failure);
                let mut detection = pin!(futures::future::try_join_all(detection).fuse());
                let used_since = Cell::new(Some(start));
                let unused = async {
                    let Some(connection) = stalled else {
                        return std::future::pending().await;
                    };
                    // Longer than the detection takes if there is data.
                    let limit = (settings.progress + settings.ping_interval * 2) * 2;
                    let mut timer = PolledTimer::new(&driver);
                    loop {
                        let now = Instant::now();
                        if !is_unused(nodes, connection) {
                            used_since.set(used_since.get().or(Some(now)));
                        } else if now - start < limit {
                            used_since.set(None);
                        } else {
                            return connection;
                        }
                        timer.sleep(USE_CHECK_INTERVAL).await;
                    }
                };
                let connection = futures::select_biased! {
                    times = detection => {
                        let used_since = used_since
                            .get()
                            .context("a node failed, but the connection carried no data")?;
                        tracing::info!(unused = ?(used_since - start), "detected the fault");
                        return times.map(|times| {
                            times.into_iter().map(|time| time - used_since).collect()
                        });
                    }
                    connection = pin!(unused.fuse()) => connection,
                };
                self.unused_connections += 1;
                injector.close(connection);
                detection.await?;
                Ok(Vec::new())
            },
        )
        .await;
        if result.is_err() {
            log_state(nodes);
        }
        result?
    }

    async fn connect(
        &mut self,
        backend: BackendKind,
        transport: &TransportOptions,
    ) -> anyhow::Result<(BackendHandle, BackendHandle, Injector)> {
        let driver: Arc<dyn SpawnDriver> = Arc::new(self.driver.clone());
        Ok(match backend {
            BackendKind::Tcp => {
                let mut proxy = None;
                let (a, b) = topology::connect_locally(driver, transport, |address| {
                    let proxy = proxy.insert(Proxy::new(address, transport.connections)?);
                    Ok(proxy.address())
                })
                .await?;
                let proxy = proxy.expect("the source is connected through the proxy");
                (a, b, Injector::Tcp(proxy))
            }
            BackendKind::Memory => {
                let mut config = transport.loopback_config();
                config.jitter_seed = Some(self.random.next());
                let (a, b) = LoopbackBackend::pair(&config);
                let faults = Injector::Memory(a.faults(), b.faults());
                (a.into_handle(), b.into_handle(), faults)
            }
        })
    }

    /// Runs both nodes in this process.
    async fn loopback_round(
        &mut self,
        backend: BackendKind,
        kind: FaultKind,
    ) -> anyhow::Result<()> {
        let source = self.choose_workload()?;
        let transport = TransportOptions {
            connections: 1 + self.choose(self.transport.connections as usize) as u32,
            ..self.transport.clone()
        };
        let connection = self.choose(transport.connections as usize) as u32;
        tracing::info!(
            %kind,
            workload = ?source.options.workload,
            connections = transport.connections,
            connection,
            "round"
        );
        let driver = self.driver.clone();
        let (a, b, injector) = self.connect(backend, &transport).await?;
        let (a, b) = futures::try_join!(
            transport.establish(Role::Source, a, source.guest_memory()),
            transport.establish(Role::Destination, b, None),
        )?;
        let (recovery_a, recovery_b) = futures::try_join!(open_recovery(&a), open_recovery(&b))?;
        let mut signals = [a.signals(), b.signals()];
        let nodes = [Arc::new(a), Arc::new(b)];
        let [a, b] = nodes.clone();
        let loads = [
            self.node_drivers[0].spawn("source", async move {
                let result = workload::drive_source(&a, &source).await;
                result.map(drop).err()
            }),
            self.node_drivers[1].spawn("destination", async move {
                let result = workload::drive_destination(&b).await;
                result.map(drop).err()
            }),
        ];
        self.sleep_before_the_fault().await;

        let start = Instant::now();
        let times = if kind == FaultKind::Abort {
            let node = self.choose(2);
            nodes[node].abort(AbortReason {
                code: 1,
                text: "test".into(),
            });
            let notice = async {
                loop {
                    match signals[1 - node].recv().await {
                        Some(Signal::PeerAbort { .. }) => return Ok(Instant::now()),
                        Some(Signal::Failed { error }) => {
                            return Err(anyhow::Error::from(error).context("the abort failed"));
                        }
                        Some(_) => {}
                        None => anyhow::bail!("the instance ended without an abort"),
                    }
                }
            };
            let time = within(&driver, END_TIMEOUT, "the notice of the abort", notice).await??;
            vec![time - start]
        } else {
            match kind {
                FaultKind::ConnectionLoss => injector.close(connection),
                FaultKind::StalledConnection => injector.stall(connection),
                _ => (0..transport.connections).for_each(|index| injector.stall(index)),
            }
            let stalled = (kind == FaultKind::StalledConnection).then_some(connection);
            self.wait_for_detection(&nodes, &mut signals, &injector, stalled, start)
                .await?
        };
        for time in times {
            self.detected(kind, time)?;
        }

        let ends = within(
            &driver,
            END_TIMEOUT,
            "the end of the operations",
            futures::future::join_all(loads),
        );
        for error in ends.await? {
            let error = error.context("the workload ended without an error")?;
            tracing::debug!(error = &*error as &dyn std::error::Error, "workload ended");
        }
        if kind == FaultKind::Abort {
            let recovery =
                async { futures::try_join!(use_recovery(recovery_a), use_recovery(recovery_b)) };
            within(&driver, END_TIMEOUT, "the recovery", recovery)
                .await?
                .context("the recovery channel failed")?;
        } else {
            drop((recovery_a, recovery_b));
        }
        let [a, b] = nodes.map(|node| Arc::into_inner(node).expect("the workload has ended"));
        let shutdown = async { futures::join!(a.shutdown(), b.shutdown()) };
        let (a, b) = within(&driver, END_TIMEOUT, "the shutdown", shutdown).await?;
        if kind == FaultKind::Abort {
            a.and(b).context("the shutdown after the abort failed")?;
        } else {
            anyhow::ensure!(a.is_err() && b.is_err(), "the failure was forgotten");
        }
        Ok(())
    }

    /// Terminates the process of the destination.
    async fn local_round(&mut self, program: Option<&Path>, kind: FaultKind) -> anyhow::Result<()> {
        let source = self.choose_workload()?;
        let driver = self.driver.clone();
        let transport = self.transport.clone();
        let (a, b) = topology::connect_locally(Arc::new(driver.clone()), &transport, Ok).await?;
        let mesh = Mesh::new("migration-harness".into())?;
        let mut process = ProcessConfig::new("destination");
        if let Some(program) = program {
            process = process.process_name(program);
        }
        let (exit, on_exit) = mesh::oneshot();
        let init = Victim {
            transport: serde_json::to_string(&transport)?,
            connections: b,
            on_exit,
        };
        mesh.launch_host(process, topology::HostMessage::Victim(init))
            .await?;
        let instance = transport
            .establish(Role::Source, a, source.guest_memory())
            .await?;
        let mut signals = instance.signals();
        let instance = Arc::new(instance);
        let node = instance.clone();
        let load = self.node_drivers[0].spawn("source", async move {
            let result = workload::drive_source(&node, &source).await;
            result.map(drop).err()
        });
        self.sleep_before_the_fault().await;

        let start = Instant::now();
        exit.send(());
        let limit = self.detection_timeout();
        let detection = wait_for_failure(&mut signals);
        let time = within(&driver, limit, "the detection of the fault", detection).await??;
        self.detected(kind, time - start)?;
        within(&driver, END_TIMEOUT, "the end of the operations", load)
            .await?
            .context("the workload ended without an error")?;
        let instance = Arc::into_inner(instance).expect("the workload has ended");
        let result = within(&driver, END_TIMEOUT, "the shutdown", instance.shutdown()).await?;
        anyhow::ensure!(result.is_err(), "the failure was forgotten");
        mesh.shutdown().await;
        Ok(())
    }
}

/// What the process of a destination that will be terminated gets.
#[derive(MeshPayload)]
pub(crate) struct Victim {
    /// The [`TransportOptions`] as JSON.
    transport: String,
    connections: BackendHandle,
    on_exit: mesh::OneshotReceiver<()>,
}

impl Victim {
    /// Runs the destination until it is terminated.
    pub async fn run(self) -> anyhow::Result<()> {
        let (_thread, driver) = DefaultPool::spawn_on_thread("harness-exit");
        driver
            .spawn("exit", async move {
                let _ = self.on_exit.await;
                // Closes no connection and stops no thread before. The system
                // does it.
                std::process::exit(0);
            })
            .detach();
        let transport: TransportOptions = serde_json::from_str(&self.transport)?;
        let instance = transport
            .establish(Role::Destination, self.connections, None)
            .await?;
        // The process ends before the workload does.
        let _ = workload::drive_destination(&instance).await;
        std::future::pending().await
    }
}

/// Disturbs two nodes in this process.
///
/// This process must do nothing else, because the function counts its threads
/// and handles.
pub async fn run_loopback_faults(
    driver: DefaultDriver,
    backend: BackendKind,
    transport: &TransportOptions,
    workload: &WorkloadOptions,
    options: &FaultOptions,
) -> anyhow::Result<FaultReport> {
    const KINDS: [FaultKind; 4] = [
        FaultKind::Abort,
        FaultKind::ConnectionLoss,
        FaultKind::StalledConnection,
        FaultKind::StalledPeer,
    ];
    Runner::new(driver, transport, workload, options)
        .run(&KINDS, async |runner, kind| {
            runner.loopback_round(backend, kind).await
        })
        .await
}

/// Terminates the process of the destination. See
/// [`run_local`](crate::run_local) for `program`.
///
/// This process must do nothing else, because the function counts its threads
/// and handles.
pub async fn run_local_faults(
    driver: DefaultDriver,
    program: Option<&Path>,
    transport: &TransportOptions,
    workload: &WorkloadOptions,
    options: &FaultOptions,
) -> anyhow::Result<FaultReport> {
    Runner::new(driver, transport, workload, options)
        .run(&[FaultKind::PeerTermination], async |runner, kind| {
            runner.local_round(program, kind).await
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn durations_have_units() {
        for (text, seconds) in [("7", 7), ("90s", 90), ("10m", 600), ("2h", 7200)] {
            assert_eq!(text.parse::<Seconds>().unwrap(), Seconds(seconds));
        }
        for text in ["", "s", "1d", "-1s", "1.5m", "99999999999999999999h"] {
            assert!(text.parse::<Seconds>().is_err(), "{text}");
        }
    }
}

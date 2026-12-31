// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Connects the nodes and runs a workload.

use crate::ByteSize;
use crate::NodeReport;
use crate::RunReport;
use crate::WorkloadOptions;
use crate::faults;
use crate::workload;
use anyhow::Context;
use guestmem::GuestMemory;
use mesh::MeshPayload;
use mesh_process::Mesh;
use mesh_process::ProcessConfig;
use migration_transport::BlockSize;
use migration_transport::CompressionPolicy;
use migration_transport::ConnectionPolicy;
use migration_transport::FailureDetection;
use migration_transport::InstanceConfig;
use migration_transport::LatencyProbes;
use migration_transport::Role;
use migration_transport::ServiceGuarantee;
use migration_transport::ServiceGuarantees;
use migration_transport::TransportInstance;
use migration_transport::backend::Backend;
use migration_transport::registry::BackendParams;
use migration_transport::registry::BackendProvider;
use migration_transport::registry::BackendRegistry;
use migration_transport_defs::BackendHandle;
use migration_transport_defs::ProviderPolicy;
use migration_transport_defs::tcp::ConnectionToken;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackBackendProvider;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_tcp::TcpBackendProvider;
use migration_transport_tcp::establish::MigrationListener;
use migration_transport_tcp::establish::connect_instance;
use migration_transport_tcp::establish::raise_system_limits;
use pal_async::DefaultPool;
use pal_async::driver::SpawnDriver;
use pal_async::task::Spawn;
use serde::Deserialize;
use serde::Serialize;
use std::net::Ipv4Addr;
use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Identifies the runs of the harness. There is one run at a time per listener.
const TOKEN: ConnectionToken = ConnectionToken(*b"openvmm-harness\0");

/// The backend of a run in one process.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum BackendKind {
    /// Local TCP connections.
    Tcp,
    /// Queues in memory.
    Memory,
}

/// The options of the transport.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, clap::Args)]
pub struct TransportOptions {
    /// The number of connections. Equal on both nodes
    #[clap(long, default_value_t = 1)]
    pub connections: u32,

    /// Use the first connection only for control frames
    #[clap(long)]
    pub dedicated_control: bool,

    /// The size of the receive buffer of each socket, or 0 to let the system
    /// decide. By default, only Linux decides
    #[clap(long)]
    pub receive_buffer: Option<ByteSize>,

    /// The size of the send buffer of each socket, or 0 to let the system
    /// decide
    #[clap(long)]
    pub send_buffer: Option<ByteSize>,

    /// The maximum number of unsent bytes in each socket, or 0 for no limit.
    /// Only for Linux
    #[clap(long)]
    pub notsent_lowat: Option<ByteSize>,

    /// The largest segmentation offload size of the network device, if it is
    /// configured. Only for Linux
    #[clap(long)]
    pub gso_size: Option<ByteSize>,

    /// Raise the limits of the system for socket buffers if they are too low.
    /// Concurrent processes must use the same lock file. Only for Linux, and
    /// needs root
    #[clap(long, value_name = "LOCK_FILE")]
    pub raise_system_limits: Option<PathBuf>,

    /// The processors for the threads of the connections, one per connection
    #[clap(long, value_delimiter = ',')]
    pub processors: Vec<u32>,

    /// Compress guest memory. Equal on both nodes
    #[clap(long)]
    pub compress: bool,

    /// The size of the blocks that are compressed independently. Equal on both
    /// nodes
    #[clap(long, default_value_t = BLOCK_SIZE)]
    pub block_size: ByteSize,

    /// The number of threads for compression and decompression
    #[clap(long, default_value_t = CODEC_THREADS)]
    pub codec_threads: usize,

    /// The size of the memory for compressed blocks
    #[clap(long)]
    pub codec_pool: Option<ByteSize>,

    /// The processors for the threads for compression and decompression
    #[clap(long, value_delimiter = ',')]
    pub codec_processors: Vec<u32>,

    /// The largest number of bytes that can be ahead of a control frame. The
    /// run fails if the other options do not guarantee this
    #[clap(long)]
    pub control_delay_limit: Option<ByteSize>,

    /// The time between two measurements of the round trip of a control frame,
    /// in milliseconds, or 0 for no measurement
    #[clap(long, default_value_t = PROBE_INTERVAL_MS)]
    pub probe_interval_ms: u64,

    /// The rate that the network and the nodes guarantee, in Mb/s. The run fails
    /// if a control frame takes longer than this rate allows
    #[clap(long)]
    pub service_rate_mbps: Option<u64>,

    /// The latency that the network and the nodes guarantee in addition, in
    /// microseconds
    #[clap(long, default_value_t = 0, requires = "service_rate_mbps")]
    pub service_latency_us: u64,

    /// The time without received data after which a node probes the other one,
    /// in milliseconds
    #[clap(long)]
    pub ping_interval_ms: Option<u64>,

    /// The time without received data after which a node fails, in milliseconds
    #[clap(long)]
    pub liveness_ms: Option<u64>,

    /// The time without progress of a connection or a channel after which a node
    /// fails, in milliseconds
    #[clap(long)]
    pub progress_ms: Option<u64>,
}

const PROBE_INTERVAL_MS: u64 = 10;

const BLOCK_SIZE: ByteSize = ByteSize(BlockSize::DEFAULT.get() as u64);

const CODEC_THREADS: usize = 2;

impl Default for TransportOptions {
    fn default() -> Self {
        Self {
            connections: 1,
            dedicated_control: false,
            receive_buffer: None,
            send_buffer: None,
            notsent_lowat: None,
            gso_size: None,
            raise_system_limits: None,
            processors: Vec::new(),
            compress: false,
            block_size: BLOCK_SIZE,
            codec_threads: CODEC_THREADS,
            codec_pool: None,
            codec_processors: Vec::new(),
            control_delay_limit: None,
            probe_interval_ms: PROBE_INTERVAL_MS,
            service_rate_mbps: None,
            service_latency_us: 0,
            ping_interval_ms: None,
            liveness_ms: None,
            progress_ms: None,
        }
    }
}

impl TransportOptions {
    fn connection_policy(&self) -> ConnectionPolicy {
        if self.dedicated_control {
            ConnectionPolicy::DedicatedControl
        } else {
            ConnectionPolicy::Shared
        }
    }

    /// Returns how the nodes detect failures.
    pub(crate) fn failure_detection(&self) -> FailureDetection {
        let mut detection = FailureDetection::default();
        for (option, value) in [
            (self.ping_interval_ms, &mut detection.ping_interval),
            (self.liveness_ms, &mut detection.liveness),
            (self.progress_ms, &mut detection.progress),
        ] {
            if let Some(time) = option {
                *value = Duration::from_millis(time);
            }
        }
        detection
    }

    pub(crate) fn loopback_config(&self) -> LoopbackConfig {
        LoopbackConfig {
            connections: self.connections,
            connection_policy: self.connection_policy(),
            ..Default::default()
        }
    }

    fn stream_limits(&self) -> anyhow::Result<TcpStreamLimits> {
        let mut limits = TcpStreamLimits::default();
        for (option, limit) in [
            (self.receive_buffer, &mut limits.receive_buffer),
            (self.send_buffer, &mut limits.send_buffer),
            (self.notsent_lowat, &mut limits.notsent_lowat),
            (self.gso_size, &mut limits.gso_bytes),
        ] {
            if let Some(size) = option {
                let size = u32::try_from(size.0).context("the socket limit is too large")?;
                *limit = (size != 0).then_some(size);
            }
        }
        if let Some(lock_file) = &self.raise_system_limits {
            raise_system_limits(&limits, lock_file)?;
        }
        Ok(limits)
    }

    fn latency_probes(&self) -> Option<LatencyProbes> {
        let service = self.service_rate_mbps.map(|rate| {
            let guarantee = ServiceGuarantee {
                rate: rate * 1_000_000 / 8,
                latency: Duration::from_micros(self.service_latency_us),
            };
            ServiceGuarantees {
                outbound: guarantee,
                inbound: guarantee,
            }
        });
        (self.probe_interval_ms != 0).then(|| LatencyProbes {
            interval: Duration::from_millis(self.probe_interval_ms),
            service,
        })
    }

    /// Creates a backend like the process that runs a VM does.
    async fn create_backend(
        &self,
        role: Role,
        handle: BackendHandle,
    ) -> anyhow::Result<Box<dyn Backend>> {
        let providers: [&'static dyn BackendProvider; 2] =
            [&TcpBackendProvider, &LoopbackBackendProvider];
        let policy = ProviderPolicy::allow(providers.map(|provider| provider.id()));
        let params = BackendParams::new(role).with_connection_policy(self.connection_policy());
        let backend = BackendRegistry::new(providers)
            .create(handle, &policy, params)
            .await
            .context("failed to create the backend")?;
        Ok(backend)
    }

    pub(crate) async fn establish(
        &self,
        role: Role,
        handle: BackendHandle,
        guest_memory: Option<GuestMemory>,
    ) -> anyhow::Result<TransportInstance> {
        let backend = self.create_backend(role, handle).await?;
        let mut config = InstanceConfig::new(role, "harness");
        config.guest_memory = guest_memory;
        config.limits.max_connections = self.connections;
        // The user chooses the buffers, so the budget must not limit them.
        config.limits.memory_budget = u64::MAX;
        config.limits.control_delay_limit = self.control_delay_limit.map(|limit| limit.0);
        config.thread_placement.connections = self.processors.iter().map(|&p| vec![p]).collect();
        config.latency_probes = self.latency_probes();
        config.timeouts.failure_detection = self.failure_detection();
        config.codec_threads = self.codec_threads;
        config.thread_placement.codec = self.codec_processors.clone();
        if let Some(size) = self.codec_pool {
            config.limits.codec_pool_bytes = size.0.try_into()?;
        }
        if self.compress {
            let block_size = u32::try_from(self.block_size.0)?;
            config.compression = CompressionPolicy::Lz4 {
                block_size: BlockSize::new(block_size).context("invalid block size")?,
                required: true,
            };
        }
        TransportInstance::establish(backend, config)
            .await
            .context("failed to establish the transport")
    }
}

/// Runs both nodes in this process.
pub async fn run_loopback(
    driver: Arc<dyn SpawnDriver>,
    backend: BackendKind,
    transport: &TransportOptions,
    options: &WorkloadOptions,
) -> anyhow::Result<RunReport> {
    let source = workload::Source::new(options)?;
    let (a, b) = match backend {
        BackendKind::Tcp => connect_locally(driver, transport, Ok).await?,
        BackendKind::Memory => {
            let (a, b) = LoopbackBackend::pair(&transport.loopback_config());
            (a.into_handle(), b.into_handle())
        }
    };
    let (a, b) = futures::try_join!(
        transport.establish(Role::Source, a, source.guest_memory()),
        transport.establish(Role::Destination, b, None),
    )?;
    // Each node has its own thread, like on two hosts.
    let (_thread, source_driver) = DefaultPool::spawn_on_thread("harness-source");
    let (_thread, destination_driver) = DefaultPool::spawn_on_thread("harness-dest");
    let destination = destination_driver.spawn("destination", workload::run_destination(b));
    let source = source_driver.spawn("source", workload::run_source(a, source));
    let outcome = join_nodes(source, destination).await?;
    Ok(RunReport {
        shared_process: true,
        ..report("loopback", transport, options, outcome)
    })
}

/// What a process of a destination gets.
#[derive(MeshPayload)]
pub(crate) enum HostMessage {
    /// From [`run_local`].
    Destination(LocalDestination),
    /// From [`run_local_faults`](crate::run_local_faults).
    Victim(faults::Victim),
}

/// What the process of the destination gets from [`run_local`].
#[derive(MeshPayload)]
pub(crate) struct LocalDestination {
    /// The [`TransportOptions`] as JSON.
    transport: String,
    connections: BackendHandle,
    result: mesh::OneshotSender<Result<(), String>>,
}

/// Runs the destination if [`run_local`] or
/// [`run_local_faults`](crate::run_local_faults) started this process, and exits
/// then.
///
/// Must be called before the process creates threads.
pub fn run_local_destination() -> anyhow::Result<()> {
    mesh_process::try_run_mesh_host("harness", async |message: HostMessage| {
        let init = match message {
            HostMessage::Destination(init) => init,
            HostMessage::Victim(victim) => return victim.run().await,
        };
        let run = async {
            let transport: TransportOptions = serde_json::from_str(&init.transport)?;
            let instance = transport
                .establish(Role::Destination, init.connections, None)
                .await?;
            workload::run_destination(instance).await
        };
        let result = run.await.map(drop);
        init.result
            .send(result.map_err(|error| format!("{error:#}")));
        Ok(())
    })
}

/// Runs the nodes in two processes on this computer.
///
/// This process is the source. It establishes all connections and passes those
/// of the destination to the other process, like the management process of a VM
/// does. `program` is the file to start, which must call
/// [`run_local_destination`]. By default, it is the one of this process.
pub async fn run_local(
    driver: Arc<dyn SpawnDriver>,
    program: Option<&Path>,
    transport: &TransportOptions,
    options: &WorkloadOptions,
) -> anyhow::Result<RunReport> {
    let source = workload::Source::new(options)?;
    let (a, b) = connect_locally(driver, transport, Ok).await?;
    let mesh = Mesh::new("migration-harness".into())?;
    let mut process = ProcessConfig::new("destination");
    if let Some(program) = program {
        process = process.process_name(program);
    }
    let (send, destination) = mesh::oneshot();
    let init = LocalDestination {
        transport: serde_json::to_string(transport)?,
        connections: b,
        result: send,
    };
    mesh.launch_host(process, HostMessage::Destination(init))
        .await?;
    let source = async {
        let guest_memory = source.guest_memory();
        let instance = transport.establish(Role::Source, a, guest_memory).await?;
        workload::run_source(instance, source).await
    };
    let destination = async {
        let result = destination.await.context("the process ended")?;
        result.map_err(anyhow::Error::msg)
    };
    let outcome = join_nodes(source, destination).await;
    mesh.shutdown().await;
    Ok(report("local", transport, options, outcome?))
}

/// Connects two nodes on this computer. `forward` gets the address of the
/// destination, and returns the one to which the source connects.
pub(crate) async fn connect_locally(
    driver: Arc<dyn SpawnDriver>,
    transport: &TransportOptions,
    forward: impl FnOnce(SocketAddr) -> std::io::Result<SocketAddr>,
) -> anyhow::Result<(BackendHandle, BackendHandle)> {
    let limits = transport.stream_limits()?;
    let address = (Ipv4Addr::LOCALHOST, 0).into();
    let listener = MigrationListener::bind(driver.clone(), address, &limits)?;
    let address = forward(listener.local_addr())?;
    let count = transport.connections;
    let (a, b) = futures::try_join!(
        connect_instance(&*driver, address, TOKEN, count, &limits),
        listener.accept_instance(TOKEN, count),
    )?;
    Ok((a.into(), b.into()))
}

/// Waits for both nodes, and returns the result of the source.
async fn join_nodes<T, U>(
    source: impl Future<Output = anyhow::Result<T>>,
    destination: impl Future<Output = anyhow::Result<U>>,
) -> anyhow::Result<T> {
    // If a node fails, the other one usually fails, too. Only one of the errors
    // is the cause.
    match futures::join!(source, destination) {
        (Ok(outcome), Ok(_)) => Ok(outcome),
        (Err(source), Err(destination)) => {
            anyhow::bail!("source failed: {source:#}; destination failed: {destination:#}")
        }
        (Err(error), Ok(_)) => Err(error.context("source failed")),
        (Ok(_), Err(error)) => Err(error.context("destination failed")),
    }
}

fn report(
    topology: &str,
    transport: &TransportOptions,
    workload: &WorkloadOptions,
    outcome: workload::Outcome,
) -> RunReport {
    RunReport {
        topology: topology.into(),
        shared_process: false,
        transport: transport.clone(),
        workload: workload.clone(),
        goodput_gbps: outcome.source.goodput(),
        verified: !workload.discard,
        latency: outcome.latency,
        source: outcome.source,
        destination: outcome.destination,
    }
}

/// Runs the destination for `runs` sources that connect to `address`, or
/// without an end. Calls `listening` with the address before the first run.
pub async fn run_listener(
    driver: Arc<dyn SpawnDriver>,
    address: SocketAddr,
    transport: &TransportOptions,
    runs: Option<u32>,
    listening: impl FnOnce(SocketAddr),
) -> anyhow::Result<Vec<NodeReport>> {
    let listener = MigrationListener::bind(driver, address, &transport.stream_limits()?)?;
    listening(listener.local_addr());
    let mut reports = Vec::new();
    while runs.is_none_or(|runs| reports.len() < runs as usize) {
        let run = async {
            let connections = listener
                .accept_instance(TOKEN, transport.connections)
                .await?;
            let instance = transport
                .establish(Role::Destination, connections.into(), None)
                .await?;
            workload::run_destination(instance).await
        };
        match run.await {
            Ok(report) => reports.push(report),
            // Without an end, the next source gets a new chance.
            Err(error) if runs.is_none() => {
                tracing::error!(error = &*error as &dyn std::error::Error, "run failed");
            }
            Err(error) => return Err(error),
        }
        if runs.is_none() {
            reports.clear();
        }
    }
    Ok(reports)
}

/// Runs the source and connects to a listener.
pub async fn run_connector(
    driver: &dyn SpawnDriver,
    address: SocketAddr,
    transport: &TransportOptions,
    options: &WorkloadOptions,
) -> anyhow::Result<RunReport> {
    let source = workload::Source::new(options)?;
    let limits = transport.stream_limits()?;
    let connections =
        connect_instance(driver, address, TOKEN, transport.connections, &limits).await?;
    let instance = transport
        .establish(Role::Source, connections.into(), source.guest_memory())
        .await?;
    let outcome = workload::run_source(instance, source).await?;
    Ok(report("remote", transport, options, outcome))
}

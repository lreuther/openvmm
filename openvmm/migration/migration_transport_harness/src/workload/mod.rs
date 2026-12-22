// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Workloads and the protocol between the two nodes that run them.
//!
//! The source describes the workload in its first request, so the destination
//! needs no options.

mod generations;
mod latency;
mod memory;
mod pull;
mod state;

pub use latency::LatencyReport;

use crate::ByteSize;
use crate::Fill;
use crate::NodeReport;
use anyhow::Context;
use guestmem::GuestMemory;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::ChannelReceiver;
use migration_transport::ChannelSender;
use migration_transport::Message;
use migration_transport::ReceiveConfig;
use migration_transport::ReceivedMessage;
use migration_transport::SendOptions;
use migration_transport::TrafficClass;
use migration_transport::TransportInstance;
use serde::Deserialize;
use serde::Serialize;

/// What the source sends.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum WorkloadKind {
    /// Guest memory. The destination writes it to its own memory.
    Memory,
    /// Guest memory, and small requests at the same time. Measures how long the
    /// requests take.
    Latency,
    /// Guest memory that the destination requests. Measures how long each request
    /// takes.
    Pull,
    /// The state of many units at the same time, each with its own channel.
    /// Measures how long each unit takes.
    State,
    /// Guest memory, and a state whose generations depend on it. Measures how
    /// long the start of a generation takes.
    Generations,
    /// Disturbs the transport while one of the other workloads runs. Only
    /// without another host.
    Faults,
}

/// The options of a workload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, clap::Args)]
pub struct WorkloadOptions {
    /// What the source sends
    #[clap(long, value_enum, default_value = "memory")]
    pub workload: WorkloadKind,

    /// The size of the guest memory
    #[clap(long, default_value = "1GiB")]
    pub size: ByteSize,

    /// How often to send the whole memory, or the state of all units
    #[clap(long, default_value_t = 1)]
    pub passes: u32,

    /// The content of the memory: zero, random, mixed, or the path of a file
    #[clap(long, default_value = "mixed")]
    pub fill: Fill,

    /// The size of the receive buffers, i.e. the largest message
    #[clap(long, default_value = "1MiB")]
    pub message_size: ByteSize,

    /// The number of receive buffers per channel
    #[clap(long, default_value_t = 16)]
    pub window: u32,

    /// The size of the contiguous parts of the memory in a message. The parts
    /// are scattered. By default, a message contains one part
    #[clap(long)]
    pub range_size: Option<ByteSize>,

    /// The number of channels. Each one sends a part of the memory
    #[clap(long, default_value_t = 1)]
    pub channels: u32,

    /// The number of threads per channel that write to the memory of the
    /// destination. The workload "generations" uses one
    #[clap(long, default_value_t = 1)]
    pub writers: u32,

    /// The number of units of the workload "state"
    #[clap(long, default_value_t = UNITS)]
    pub units: u32,

    /// The number of generations of the workload "generations"
    #[clap(long, default_value_t = GENERATIONS)]
    pub generations: u32,

    /// Do not write the data to the memory of the destination, and do not
    /// compare it
    #[clap(long)]
    pub discard: bool,
}

/// The number of units with state in a typical VM.
const UNITS: u32 = 42;

const GENERATIONS: u32 = 100;

impl Default for WorkloadOptions {
    fn default() -> Self {
        Self {
            workload: WorkloadKind::Memory,
            size: ByteSize(1 << 30),
            passes: 1,
            fill: Fill::Mixed,
            message_size: ByteSize(1 << 20),
            window: 16,
            range_size: None,
            channels: 1,
            writers: 1,
            units: UNITS,
            generations: GENERATIONS,
            discard: false,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
enum Request {
    /// Prepares the destination.
    Start(WorkloadOptions),
    /// All data is processed. Contains the checksum of the memory.
    Finish { checksum: Option<u64> },
}

#[derive(Debug, Serialize, Deserialize)]
enum Response {
    Ready,
    Report(Box<NodeReport>),
    Error(String),
}

/// The channel for requests from the source to the destination.
async fn open_control(instance: &TransportInstance) -> anyhow::Result<Channel> {
    let key = ChannelKey::new("harness")?;
    let config = ChannelConfig {
        receive: ReceiveConfig::window(2, 16 * 1024),
        class: TrafficClass::Control,
        ..Default::default()
    };
    instance
        .open_channel(&key, config)
        .await
        .context("failed to open the control channel")
}

async fn call(sender: &ChannelSender, request: &Request) -> anyhow::Result<Response> {
    let request = serde_json::to_vec(request)?;
    let response = sender
        .request(Message::new().copy(&request), &SendOptions::default())
        .await?;
    let parsed = serde_json::from_slice(response.data());
    response.ack();
    match parsed.context("invalid response")? {
        Response::Error(error) => anyhow::bail!("destination failed: {error}"),
        response => Ok(response),
    }
}

async fn next_request(
    receiver: &mut ChannelReceiver,
) -> anyhow::Result<Option<(Request, ReceivedMessage)>> {
    let Some(message) = receiver.recv().await? else {
        return Ok(None);
    };
    let request = serde_json::from_slice(message.data()).context("invalid request")?;
    Ok(Some((request, message)))
}

async fn respond(message: ReceivedMessage, response: &Response) -> anyhow::Result<()> {
    let response = serde_json::to_vec(response)?;
    message
        .respond(Message::new().copy(&response), &SendOptions::default())
        .await?;
    Ok(())
}

/// The results of both nodes.
pub struct Outcome {
    pub source: NodeReport,
    pub destination: NodeReport,
    pub latency: Option<LatencyReport>,
}

/// A workload that is ready to run.
pub struct Source {
    pub options: WorkloadOptions,
    /// `None` if the workload uses no guest memory.
    memory: Option<memory::Source>,
}

impl Source {
    /// Prepares a workload.
    pub fn new(options: &WorkloadOptions) -> anyhow::Result<Self> {
        anyhow::ensure!(options.passes != 0, "the number of passes must not be zero");
        let memory = match options.workload {
            WorkloadKind::State => None,
            WorkloadKind::Faults => anyhow::bail!("the workload \"faults\" runs only on one host"),
            _ => Some(memory::Source::new(options)?),
        };
        Ok(Self {
            options: options.clone(),
            memory,
        })
    }

    /// Returns the memory that the transport must use.
    pub fn guest_memory(&self) -> Option<GuestMemory> {
        self.memory.as_ref().map(|source| source.memory.clone())
    }

    fn memory(&self) -> &memory::Source {
        self.memory.as_ref().expect("the workload uses memory")
    }
}

/// Runs a workload on the source, and ends the instance.
pub async fn run_source(instance: TransportInstance, source: Source) -> anyhow::Result<Outcome> {
    let outcome = drive_source(&instance, &source).await?;
    instance.shutdown().await?;
    Ok(outcome)
}

/// Runs a workload on the source.
pub async fn drive_source(
    instance: &TransportInstance,
    source: &Source,
) -> anyhow::Result<Outcome> {
    let (sender, mut receiver) = open_control(instance).await?.split();
    let start = Request::Start(source.options.clone());
    let Response::Ready = call(&sender, &start).await? else {
        anyhow::bail!("unexpected response");
    };
    let mut latency = None;
    let report = match source.options.workload {
        WorkloadKind::Memory => source.memory().run(instance).await?,
        WorkloadKind::Latency => {
            let probe = latency::Probe::start(instance).await?;
            let report = source.memory().run(instance).await?;
            latency = Some(probe.finish().await?);
            report
        }
        WorkloadKind::State => {
            let (report, units) = state::send(instance, &source.options).await?;
            report.with_times("state of a unit", units)
        }
        WorkloadKind::Generations => {
            let (report, starts) = generations::send(instance, source.memory()).await?;
            report.with_times("start of a generation", starts)
        }
        WorkloadKind::Pull => pull::send(instance, source.memory()).await?,
        WorkloadKind::Faults => unreachable!("there is no source"),
    };
    // The bounds count only if the user states what the network guarantees.
    anyhow::ensure!(
        report.transport.control_delay_exceeded == 0,
        "{} round trips of control frames exceeded the bounds",
        report.transport.control_delay_exceeded
    );
    let finish = Request::Finish {
        checksum: source.memory.as_ref().and_then(|source| source.checksum),
    };
    let Response::Report(destination) = call(&sender, &finish).await? else {
        anyhow::bail!("unexpected response");
    };
    sender.finish().await?;
    anyhow::ensure!(receiver.recv().await?.is_none(), "unexpected request");
    Ok(Outcome {
        source: report,
        destination: *destination,
        latency,
    })
}

/// Runs the workload that the source requests, and ends the instance.
pub async fn run_destination(instance: TransportInstance) -> anyhow::Result<NodeReport> {
    let (report, result) = drive_destination(&instance).await?;
    instance.shutdown().await?;
    result?;
    Ok(report)
}

/// Runs the workload that the source requests. Also returns whether the
/// destination got the right data.
pub async fn drive_destination(
    instance: &TransportInstance,
) -> anyhow::Result<(NodeReport, anyhow::Result<()>)> {
    let (sender, mut receiver) = open_control(instance).await?.split();
    let Some((Request::Start(options), message)) = next_request(&mut receiver).await? else {
        anyhow::bail!("unexpected request");
    };
    let workload = options.workload;
    let destination = match memory::Destination::new(options) {
        Ok(destination) => destination,
        Err(error) => {
            respond(message, &Response::Error(format!("{error:#}"))).await?;
            return Err(error);
        }
    };
    respond(message, &Response::Ready).await?;
    let report = match workload {
        WorkloadKind::Memory => destination.run(instance).await?,
        WorkloadKind::Latency => {
            let responder = latency::respond(instance).await?;
            let report = destination.run(instance).await?;
            responder.await?;
            report
        }
        WorkloadKind::State => state::receive(instance, &destination.options).await?,
        WorkloadKind::Generations => generations::receive(instance, &destination).await?,
        WorkloadKind::Pull => {
            let (report, times) = pull::receive(instance, &destination).await?;
            report.with_times("answers to requests for memory", times)
        }
        WorkloadKind::Faults => anyhow::bail!("unexpected workload"),
    };
    let Some((Request::Finish { checksum }, message)) = next_request(&mut receiver).await? else {
        anyhow::bail!("unexpected request");
    };
    let result = destination.verify(checksum);
    let response = match &result {
        Ok(()) => Response::Report(Box::new(report.clone())),
        Err(error) => Response::Error(format!("{error:#}")),
    };
    respond(message, &response).await?;
    sender.finish().await?;
    anyhow::ensure!(receiver.recv().await?.is_none(), "unexpected request");
    Ok((report, result))
}

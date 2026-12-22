// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Transfers the guest memory that the destination requests.
//!
//! The destination sends lists of ranges on one channel, and the source sends
//! their content on another one. A VM that already runs on the destination can
//! get its missing pages like that.

use super::memory;
use super::memory::Range;
use crate::NodeReport;
use crate::measure::Measurement;
use anyhow::Context;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::Message;
use migration_transport::ReceiveConfig;
use migration_transport::SendConfig;
use migration_transport::SendOptions;
use migration_transport::TrafficClass;
use migration_transport::TransportInstance;
use std::collections::HashMap;
use std::time::Duration;
use std::time::Instant;
use zerocopy::FromBytes;
use zerocopy::IntoBytes;

/// The number of requests that the source did not answer yet.
const PENDING_REQUESTS: usize = 8;

async fn open_requests(
    instance: &TransportInstance,
    receive: ReceiveConfig,
) -> anyhow::Result<Channel> {
    let config = ChannelConfig {
        receive,
        send: SendConfig::buffers(PENDING_REQUESTS as u32),
        class: TrafficClass::Control,
        ..Default::default()
    };
    instance
        .open_channel(&ChannelKey::new("pull")?, config)
        .await
        .context("failed to open the channel for the requests")
}

/// Sends the ranges that the destination requests.
pub async fn send(
    instance: &TransportInstance,
    source: &memory::Source,
) -> anyhow::Result<NodeReport> {
    let mut receive = ReceiveConfig::window(PENDING_REQUESTS as u32, source.head_size());
    // The destination receives no memory while it waits for a free buffer of this
    // channel. A buffer becomes free only after the source answered all requests
    // before it, so the source must answer them in order.
    receive.in_order = true;
    let (unused, mut requests) = open_requests(instance, receive).await?.split();
    let (sender, mut receiver) = source.open_channel(instance, 0).await?.split();
    let measurement = Measurement::start(instance);
    let (mut messages, mut bytes) = (0, 0);
    while let Some(request) = requests.recv().await? {
        let ranges = <[Range]>::ref_from_bytes(request.data())
            .map_err(|_| anyhow::anyhow!("invalid request"))?;
        source
            .send_ranges(&sender, ranges.iter().map(Range::get))
            .await?;
        messages += 1;
        bytes += ranges.iter().map(|range| range.get().len).sum::<u64>();
        request.ack_now();
    }
    unused.finish().await?;
    sender.finish().await?;
    let seconds = measurement.seconds();
    anyhow::ensure!(receiver.recv().await?.is_none(), "unexpected message");
    Ok(measurement.finish(instance, seconds, messages, bytes))
}

/// Requests all guest memory. Also returns how long each request took.
pub async fn receive(
    instance: &TransportInstance,
    destination: &memory::Destination,
) -> anyhow::Result<(NodeReport, Vec<Duration>)> {
    let requests = open_requests(instance, ReceiveConfig::none()).await?;
    let (requests, mut unused) = requests.split();
    let memory = destination.open_channel(instance, 0, false).await?;
    let (sender, mut receiver) = memory.split();
    let measurement = Measurement::start(instance);

    let mut remaining = destination.messages()?;
    let mut pending = HashMap::new();
    let mut times = Vec::new();
    let mut bytes = 0;
    loop {
        while pending.len() < PENDING_REQUESTS
            && let Some(ranges) = remaining.next()
        {
            let ranges: Vec<Range> = ranges.map(Range::from).collect();
            pending.insert(ranges[0].get().gpa, Instant::now());
            let message = Message::new().copy(ranges.as_bytes());
            let _ticket = requests.send(message, &SendOptions::default()).await?;
        }
        if pending.is_empty() {
            break;
        }
        let message = receiver.recv().await?.context("a request has no answer")?;
        let (first, len) = destination.write_ranges(message.data())?;
        message.ack();
        let start = pending
            .remove(&first)
            .context("the source sent other memory")?;
        times.push(start.elapsed());
        bytes += len;
    }
    requests.finish().await?;
    anyhow::ensure!(receiver.recv().await?.is_none(), "unexpected message");
    sender.finish().await?;
    let seconds = measurement.seconds();
    anyhow::ensure!(unused.recv().await?.is_none(), "unexpected message");
    let messages = times.len() as u64;
    Ok((
        measurement.finish(instance, seconds, messages, bytes),
        times,
    ))
}

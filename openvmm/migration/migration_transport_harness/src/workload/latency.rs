// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Measures how long small requests take, without and with load.
//!
//! The requests use a `Control`-class channel. Each node uses its own thread for
//! them, so that they do not wait for the workload.

use crate::Distribution;
use anyhow::Context;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::ChannelSender;
use migration_transport::Message;
use migration_transport::ReceiveConfig;
use migration_transport::SendOptions;
use migration_transport::TrafficClass;
use migration_transport::TransportInstance;
use pal_async::DefaultPool;
use pal_async::task::Spawn;
use pal_async::task::Task;
use pal_async::timer::PolledTimer;
use serde::Deserialize;
use serde::Serialize;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

const REQUEST_SIZE: u32 = 256;

const INTERVAL: Duration = Duration::from_millis(1);

/// The number of requests before the load starts.
const IDLE_REQUESTS: usize = 200;

/// The round trips of requests.
#[derive(Debug, Copy, Clone, PartialEq, Serialize, Deserialize)]
pub struct LatencyReport {
    /// Without other data.
    pub idle: Distribution,
    /// While guest memory is transferred.
    pub loaded: Distribution,
}

async fn open(instance: &TransportInstance) -> anyhow::Result<Channel> {
    let key = ChannelKey::new("latency")?;
    let config = ChannelConfig {
        receive: ReceiveConfig::window(2, REQUEST_SIZE),
        class: TrafficClass::Control,
        ..Default::default()
    };
    instance
        .open_channel(&key, config)
        .await
        .context("failed to open the latency channel")
}

/// Answers the requests until the source closes the channel.
pub async fn respond(instance: &TransportInstance) -> anyhow::Result<Task<anyhow::Result<()>>> {
    let (sender, mut receiver) = open(instance).await?.split();
    let (_thread, driver) = DefaultPool::spawn_on_thread("harness-latency");
    Ok(driver.spawn("latency", async move {
        while let Some(request) = receiver.recv().await? {
            let content = request.data().to_vec();
            let response = Message::new().copy(&content);
            request.respond(response, &SendOptions::default()).await?;
        }
        sender.finish().await?;
        Ok(())
    }))
}

/// The source of the requests.
pub struct Probe {
    idle: Distribution,
    stop: Arc<AtomicBool>,
    task: Task<anyhow::Result<Vec<Duration>>>,
}

async fn measure(sender: &ChannelSender) -> anyhow::Result<Duration> {
    let content = [0xa5; REQUEST_SIZE as usize];
    let start = Instant::now();
    let response = sender
        .request(Message::new().copy(&content), &SendOptions::default())
        .await?;
    let time = start.elapsed();
    anyhow::ensure!(response.data() == content, "the response is different");
    response.ack();
    Ok(time)
}

impl Probe {
    /// Measures the requests without load, and continues in the background.
    pub async fn start(instance: &TransportInstance) -> anyhow::Result<Self> {
        let (sender, mut receiver) = open(instance).await?.split();
        let (_thread, driver) = DefaultPool::spawn_on_thread("harness-latency");
        let (sender, idle) = driver
            .spawn("idle", {
                async move {
                    let mut times = Vec::new();
                    for _ in 0..IDLE_REQUESTS {
                        times.push(measure(&sender).await?);
                    }
                    anyhow::Ok((sender, times))
                }
            })
            .await?;
        let stop = Arc::new(AtomicBool::new(false));
        let task = driver.clone().spawn("latency", {
            let stop = stop.clone();
            async move {
                let mut timer = PolledTimer::new(&driver);
                let mut times = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    times.push(measure(&sender).await?);
                    timer.sleep(INTERVAL).await;
                }
                sender.finish().await?;
                anyhow::ensure!(receiver.recv().await?.is_none(), "unexpected request");
                Ok(times)
            }
        });
        Ok(Self {
            idle: idle.into(),
            stop,
            task,
        })
    }

    /// Ends the measurement, and closes the channel.
    pub async fn finish(self) -> anyhow::Result<LatencyReport> {
        self.stop.store(true, Ordering::Relaxed);
        Ok(LatencyReport {
            idle: self.idle,
            loaded: self.task.await?.into(),
        })
    }
}

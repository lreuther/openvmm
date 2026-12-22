// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Starts generations under load.
//!
//! One channel transfers guest memory all the time. A second channel transfers a
//! state that depends on it: its generation starts only after the destination
//! has written the guest memory of the previous generation. The owner of the
//! first channel does not know when this is necessary. It ends its generation
//! when the transport requests it.

use super::memory;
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
use migration_transport::TransportInstance;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use zerocopy::FromBytes;
use zerocopy::Immutable;
use zerocopy::IntoBytes;
use zerocopy::KnownLayout;
use zerocopy::little_endian::U64;

/// The state of a generation.
#[repr(C)]
#[derive(Copy, Clone, FromBytes, IntoBytes, Immutable, KnownLayout)]
struct State {
    generation: U64,
    /// The number of memory messages that the destination must have processed.
    memory_messages: U64,
}

async fn open_state(
    instance: &TransportInstance,
    receive: ReceiveConfig,
) -> anyhow::Result<Channel> {
    let config = ChannelConfig {
        receive,
        send: SendConfig::buffers(2),
        ..Default::default()
    };
    instance
        .open_channel(&ChannelKey::new("state")?, config)
        .await
        .context("failed to open the state channel")
}

/// Sends guest memory and the states. Also returns how long the start of each
/// generation took.
pub async fn send(
    instance: &TransportInstance,
    source: &memory::Source,
) -> anyhow::Result<(NodeReport, Vec<Duration>)> {
    let memory = source.open_channel(instance, 0).await?;
    let state = open_state(instance, ReceiveConfig::none()).await?;
    instance.set_generation_dependencies(state.id(), &[memory.id()])?;
    let measurement = Measurement::start(instance);

    // The number of memory messages until the end of a generation.
    let ended = Mutex::new(BTreeMap::new());
    let is_done = AtomicBool::new(false);
    let send_memory = async {
        let (sender, mut receiver) = memory.split();
        let requests = sender.generation_requests();
        let mut generation = 0;
        let mut sent = 0;
        while !is_done.load(Ordering::Relaxed) || sent < source.messages() {
            if let Some(request) = requests.current()
                && request.end_through >= generation
            {
                sender.end_generation(request.end_through)?;
                ended.lock().insert(request.end_through, sent);
                generation = request.end_through + 1;
                sender.begin_generation(generation).await?;
            }
            source.send(&sender, sent % source.messages()).await?;
            sent += 1;
        }
        sender.finish().await?;
        anyhow::ensure!(receiver.recv().await?.is_none(), "unexpected message");
        anyhow::Ok(sent)
    };
    let send_states = async {
        let (sender, mut receiver) = state.split();
        let mut times = Vec::new();
        for generation in 1..=u64::from(source.options.generations) {
            let start = Instant::now();
            sender.begin_generation(generation).await?;
            times.push(start.elapsed());
            let memory_messages = *ended
                .lock()
                .get(&(generation - 1))
                .context("a generation started too early")?;
            let state = State {
                generation: generation.into(),
                memory_messages: memory_messages.into(),
            };
            let message = Message::new().copy(state.as_bytes());
            let ticket = sender.send(message, &SendOptions::default()).await?;
            ticket.completed().await?;
        }
        is_done.store(true, Ordering::Relaxed);
        sender.finish().await?;
        anyhow::ensure!(receiver.recv().await?.is_none(), "unexpected message");
        anyhow::Ok(times)
    };
    let (messages, times) = futures::try_join!(send_memory, send_states)?;
    let seconds = measurement.seconds();
    let bytes = (0..messages).map(|i| source.message_bytes(i % source.messages()));
    Ok((
        measurement.finish(instance, seconds, messages, bytes.sum()),
        times,
    ))
}

/// Receives guest memory and the states.
pub async fn receive(
    instance: &TransportInstance,
    destination: &memory::Destination,
) -> anyhow::Result<NodeReport> {
    // The same page arrives several times, so the order is important.
    let memory = destination.open_channel(instance, 0, true).await?;
    let receive = ReceiveConfig::window(2, size_of::<State>() as u32);
    let state = open_state(instance, receive).await?;
    let measurement = Measurement::start(instance);

    let processed = AtomicU64::new(0);
    let receive_memory = async {
        let (sender, mut receiver) = memory.split();
        let mut bytes = 0;
        while let Some(message) = receiver.recv().await? {
            bytes += destination.write(message.data())?;
            processed.fetch_add(1, Ordering::Relaxed);
            message.ack();
        }
        sender.finish().await?;
        anyhow::Ok(bytes)
    };
    let receive_states = async {
        let (sender, mut receiver) = state.split();
        while let Some(message) = receiver.recv().await? {
            let state = State::read_from_bytes(message.data())
                .map_err(|_| anyhow::anyhow!("invalid state"))?;
            anyhow::ensure!(
                state.generation.get() == message.generation()
                    && state.memory_messages.get() <= processed.load(Ordering::Relaxed),
                "a state arrived before its guest memory"
            );
            message.ack_now();
        }
        sender.finish().await?;
        anyhow::Ok(())
    };
    let (bytes, ()) = futures::try_join!(receive_memory, receive_states)?;
    let seconds = measurement.seconds();
    Ok(measurement.finish(instance, seconds, processed.into_inner(), bytes))
}

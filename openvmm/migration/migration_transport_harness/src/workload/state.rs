// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Transfers the state of many small units, like the devices of a VM.
//!
//! Each unit has its own channel. The source first announces the size of the
//! state with a request, and then sends the state as a sequence of messages. The
//! last one is a request, whose response contains the checksum of the state.

use super::WorkloadOptions;
use crate::NodeReport;
use crate::measure::Measurement;
use anyhow::Context;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::Message;
use migration_transport::ReceiveConfig;
use migration_transport::ReceivedMessage;
use migration_transport::SendConfig;
use migration_transport::SendOptions;
use migration_transport::TransportInstance;
use std::time::Duration;
use std::time::Instant;

/// The largest message. The state of most devices fits into one.
const MAX_MESSAGE_SIZE: u64 = 64 * 1024;

const WINDOW: u32 = 4;

const RESPONSE_SIZE: u32 = size_of::<u64>() as u32;

/// Returns the size of the state of a unit. The first three units resemble the
/// processors, VMBus and the TPM. All others are simple devices.
fn unit_size(unit: u32) -> usize {
    match unit {
        0 => 2 * 1024 * 1024 + 17,
        1 => 200 * 1024,
        2 => 36 * 1024,
        _ => 300 << (unit % 6),
    }
}

/// Returns the state of a unit. It differs in each pass.
fn unit_state(pass: u32, unit: u32) -> Vec<u8> {
    let mut value = (u64::from(pass) << 32) | u64::from(unit) | 1;
    (0..unit_size(unit))
        .map(|_| {
            value = value.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            (value >> 56) as u8
        })
        .collect()
}

fn checksum(data: &[u8]) -> u64 {
    data.iter().fold(0xcbf2_9ce4_8422_2325, |sum, &byte| {
        (sum ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn message_size(options: &WorkloadOptions) -> u32 {
    options.message_size.0.clamp(1, MAX_MESSAGE_SIZE) as u32
}

async fn open(
    instance: &TransportInstance,
    pass: u32,
    unit: u32,
    config: ChannelConfig,
) -> anyhow::Result<Channel> {
    let key = ChannelKey::new(&format!("state/{pass}/{unit}"))?;
    instance
        .open_channel(&key, config)
        .await
        .context("failed to open the channel of a unit")
}

fn number(data: &[u8]) -> anyhow::Result<u64> {
    let bytes = data.try_into().context("invalid message")?;
    Ok(u64::from_le_bytes(bytes))
}

/// Sends the state of all units at the same time. Also returns how long each
/// unit took.
pub async fn send(
    instance: &TransportInstance,
    options: &WorkloadOptions,
) -> anyhow::Result<(NodeReport, Vec<Duration>)> {
    let message_size = message_size(options);
    let mut receive = ReceiveConfig::window(1, RESPONSE_SIZE);
    receive.response_buffers = Some(1);
    let config = ChannelConfig {
        receive,
        send: SendConfig::buffers(WINDOW),
        ..Default::default()
    };
    let send_unit = async |pass, unit| {
        let state = unit_state(pass, unit);
        let start = Instant::now();
        let (sender, mut receiver) = open(instance, pass, unit, config).await?.split();
        let call = async |content: &[u8]| {
            let message = Message::new().copy(content);
            let response = sender.request(message, &SendOptions::default()).await?;
            let result = number(response.data());
            response.ack();
            result
        };
        let size = state.len() as u64;
        anyhow::ensure!(call(&size.to_le_bytes()).await? == size, "invalid response");
        let mut parts = state.chunks(message_size as usize);
        let last = parts.next_back().expect("the state is not empty");
        for part in parts {
            let message = Message::new().copy(part);
            let _ticket = sender.send(message, &SendOptions::default()).await?;
        }
        anyhow::ensure!(
            call(last).await? == checksum(&state),
            "the state of a unit is different"
        );
        let time = start.elapsed();
        sender.finish().await?;
        anyhow::ensure!(receiver.recv().await?.is_none(), "unexpected message");
        anyhow::Ok((
            time,
            state.len().div_ceil(message_size as usize) as u64 + 1,
            size,
        ))
    };
    let measurement = Measurement::start(instance);
    let mut results = Vec::new();
    for pass in 0..options.passes {
        let units = (0..options.units).map(|unit| send_unit(pass, unit));
        results.extend(futures::future::try_join_all(units).await?);
    }
    let seconds = measurement.seconds();
    let report = measurement.finish(
        instance,
        seconds,
        results.iter().map(|(_, messages, _)| messages).sum(),
        results.iter().map(|(_, _, size)| size).sum(),
    );
    Ok((report, results.iter().map(|(time, ..)| *time).collect()))
}

/// Receives the state of all units.
pub async fn receive(
    instance: &TransportInstance,
    options: &WorkloadOptions,
) -> anyhow::Result<NodeReport> {
    let mut receive = ReceiveConfig::window(WINDOW, message_size(options).max(RESPONSE_SIZE));
    receive.in_order = true;
    let config = ChannelConfig {
        receive,
        send: SendConfig::buffers(WINDOW),
        ..Default::default()
    };
    let receive_unit = async |pass, unit| {
        let (sender, mut receiver) = open(instance, pass, unit, config).await?.split();
        let respond = async |message: ReceivedMessage, content: u64| {
            let content = content.to_le_bytes();
            let response = Message::new().copy(&content);
            message.respond(response, &SendOptions::default()).await
        };
        let first = receiver.recv().await?.context("the state is missing")?;
        let size = number(first.data())?;
        respond(first, size).await?;
        let (mut state, mut messages) = (Vec::new(), 1);
        while let Some(message) = receiver.recv().await? {
            messages += 1;
            state.extend_from_slice(message.data());
            if message.is_request() {
                respond(message, checksum(&state)).await?;
            } else {
                message.ack();
            }
        }
        anyhow::ensure!(state.len() as u64 == size, "the state is incomplete");
        sender.finish().await?;
        anyhow::Ok((messages, size))
    };
    let measurement = Measurement::start(instance);
    let mut results = Vec::new();
    for pass in 0..options.passes {
        let units = (0..options.units).map(|unit| receive_unit(pass, unit));
        results.extend(futures::future::try_join_all(units).await?);
    }
    let seconds = measurement.seconds();
    Ok(measurement.finish(
        instance,
        seconds,
        results.iter().map(|(messages, _)| messages).sum(),
        results.iter().map(|(_, size)| size).sum(),
    ))
}

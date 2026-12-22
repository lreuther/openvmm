// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for the detection of failures, and for the end of an instance after a
//! failure.

use crate::support;
use crate::support::*;
use futures::FutureExt;
use migration_transport::AbortReason;
use migration_transport::ChannelId;
use migration_transport::ConnectionPolicy;
use migration_transport::FailureDetection;
use migration_transport::FatalError;
use migration_transport::InstanceConfig;
use migration_transport::Message;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::SetupError;
use migration_transport::Signal;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport::backend::BackendError;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::ReceiveProgress;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::async_test;
use pal_async::timer::Instant;
use pal_async::timer::PolledTimer;
use std::sync::Arc;
use std::time::Duration;
use test_with_tracing::test;

const LIVENESS: Duration = Duration::from_millis(120);

const FAST: FailureDetection = FailureDetection {
    ping_interval: Duration::from_millis(30),
    liveness: LIVENESS,
    progress: LIVENESS,
};

/// For tests in which the detection must not find a failure. The computer can
/// be busy with other work.
const SLOW: FailureDetection = FailureDetection {
    ping_interval: Duration::from_millis(50),
    liveness: Duration::from_millis(1500),
    progress: Duration::from_millis(1500),
};

fn fast_config(driver: &DefaultDriver, role: Role) -> InstanceConfig {
    let mut config = config(driver, role);
    config.timeouts.failure_detection = FAST;
    config
}

/// Waits for the failure of an instance.
async fn failure(driver: &DefaultDriver, instance: &TransportInstance) -> Arc<FatalError> {
    let mut signals = instance.signals();
    loop {
        match within(driver, signals.recv()).await {
            Some(Signal::Failed { error }) => return error,
            Some(_) => {}
            None => panic!("instance ended without an error"),
        }
    }
}

#[async_test]
async fn silent_peer_fails_the_instance(driver: DefaultDriver) {
    let config = fast_config(&driver, Role::Source);
    let start = Instant::now();
    let (instance, peer) = establish_with_peer(&driver, config, &capabilities(1)).await;
    let instance = instance.unwrap();
    // The instance asks before it gives up.
    within(&driver, peer.receive_type(FrameType::PING)).await;
    assert!(instance.signals().recv().now_or_never().is_none());
    let error = failure(&driver, &instance).await;
    assert!(matches!(*error, FatalError::LivenessTimeout(LIVENESS)));
    assert!(Instant::now() - start >= LIVENESS);
}

#[async_test]
async fn answers_keep_the_instance_alive(driver: DefaultDriver) {
    let mut config = config(&driver, Role::Source);
    config.timeouts.failure_detection = SLOW;
    let (instance, peer) = establish_with_peer(&driver, config, &capabilities(1)).await;
    let instance = instance.unwrap();
    let mut last = 0;
    let start = Instant::now();
    while Instant::now() - start < SLOW.liveness * 5 / 4 {
        let frame = within(&driver, peer.receive_type(FrameType::PING)).await;
        let Ok(ControlMessage::Ping { nonce }) =
            ControlMessage::parse(FrameType::PING, &frame.payload)
        else {
            panic!("invalid frame")
        };
        assert!(nonce > last);
        last = nonce;
        peer.send(&ControlMessage::Pong {
            nonce,
            received: &[ReceiveProgress {
                // `HELLO`, `CAPABILITIES`, and the probes.
                frames: (2 + nonce).into(),
                activity: 0.into(),
            }],
        });
    }
    assert!(instance.signals().recv().now_or_never().is_none());
}

#[async_test]
async fn idle_instances_stay_alive(driver: DefaultDriver) {
    let config = |role| {
        let mut config = config(&driver, role);
        config.timeouts.failure_detection = SLOW;
        config
    };
    let pair = LoopbackBackend::pair(&LoopbackConfig::default());
    let (a, b) = within(
        &driver,
        try_establish(pair, config(Role::Source), config(Role::Destination)),
    )
    .await;
    let nodes = (a.unwrap(), b.unwrap());
    PolledTimer::new(&driver).sleep(SLOW.liveness * 5 / 4).await;
    assert!(nodes.0.signals().recv().now_or_never().is_none());
    assert!(nodes.1.signals().recv().now_or_never().is_none());
    shut_down(&driver, nodes).await;
}

/// The first connection works, but another one does not. The sender notices that
/// it cannot write, and the receiver that a message is missing.
#[async_test]
async fn stalled_connection_fails_both_nodes(driver: DefaultDriver) {
    for sender_detects in [false, true] {
        let loopback = LoopbackConfig {
            connections: 2,
            ..Default::default()
        };
        let pair = LoopbackBackend::pair(&loopback);
        let faults = pair.0.faults();
        let config = |role, is_fast| {
            if is_fast {
                fast_config(&driver, role)
            } else {
                config(&driver, role)
            }
        };
        let (a, b) = within(
            &driver,
            try_establish(
                pair,
                config(Role::Source, sender_detects),
                config(Role::Destination, !sender_detects),
            ),
        )
        .await;
        let nodes = (a.unwrap(), b.unwrap());
        // Larger than what a connection holds.
        const SIZE: u32 = 2 * 1024 * 1024;
        let channel = window(4, SIZE);
        let (a, b) = within(&driver, open(&nodes, "channel", channel, channel)).await;
        let ((sender, _a), (_b, _receiver)) = (a.split(), b.split());
        faults.pause(1);
        let content = vec![0; SIZE as usize];
        for _ in 0..4 {
            let message = Message::new().copy(&content);
            let _ticket = within(&driver, sender.send(message, &SendOptions::default()))
                .await
                .unwrap();
        }
        if sender_detects {
            let error = failure(&driver, &nodes.0).await;
            assert!(
                matches!(
                    &*error,
                    FatalError::Backend(BackendError::ProgressTimeout { connection: 1, .. })
                ),
                "{error:?}"
            );
        } else {
            let error = failure(&driver, &nodes.1).await;
            assert!(
                matches!(
                    &*error,
                    FatalError::GapTimeout {
                        channel: ChannelId(1),
                        ..
                    }
                ),
                "{error:?}"
            );
        }
    }
}

/// The last message is on a stalled connection. The connection has accepted it,
/// and the receiver does not know of it. Only the answers to probes show this.
#[async_test]
async fn stall_after_the_last_message_is_detected(driver: DefaultDriver) {
    let loopback = LoopbackConfig {
        connections: 2,
        connection_policy: ConnectionPolicy::DedicatedControl,
        ..Default::default()
    };
    let pair = LoopbackBackend::pair(&loopback);
    let faults = pair.0.faults();
    let (source, destination) = (
        fast_config(&driver, Role::Source),
        config(&driver, Role::Destination),
    );
    let (a, b) = within(&driver, try_establish(pair, source, destination)).await;
    let nodes = (a.unwrap(), b.unwrap());
    let channel = window(4, 16);
    let (a, b) = within(&driver, open(&nodes, "channel", channel, channel)).await;
    let ((sender, _a), (_b, _receiver)) = (a.split(), b.split());
    faults.pause(1);
    let options = SendOptions::default();
    let send = sender.send(Message::new(), &options);
    let ticket = within(&driver, send).await.unwrap();
    let error = failure(&driver, &nodes.0).await;
    assert!(
        matches!(
            &*error,
            FatalError::Backend(BackendError::ProgressTimeout { connection: 1, .. })
        ),
        "{error:?}"
    );
    assert!(matches!(
        within(&driver, ticket.completed()).await,
        Err(TransportError::Failed(_))
    ));
}

/// The receiver can need any time to process a message.
#[async_test]
async fn slow_receiver_is_not_a_failure(driver: DefaultDriver) {
    let loopback = LoopbackConfig {
        connections: 3,
        ..Default::default()
    };
    let config = |role| {
        let mut config = config(&driver, role);
        config.timeouts.failure_detection = SLOW;
        config
    };
    let pair = LoopbackBackend::pair(&loopback);
    let (a, b) = within(
        &driver,
        try_establish(pair, config(Role::Source), config(Role::Destination)),
    )
    .await;
    let nodes = (a.unwrap(), b.unwrap());
    let channel = window(6, 16);
    let (a, b) = within(&driver, open(&nodes, "channel", channel, channel)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let mut messages = Vec::new();
    let options = SendOptions::default();
    for _ in 0..6 {
        let send = sender.send(Message::new(), &options);
        let _ticket = within(&driver, send).await.unwrap();
        messages.push(within(&driver, receiver.recv()).await.unwrap().unwrap());
    }
    PolledTimer::new(&driver)
        .sleep(SLOW.liveness.max(SLOW.progress) * 5 / 4)
        .await;
    messages.into_iter().for_each(|message| message.ack_now());
    within(&driver, sender.flush()).await.unwrap();
    assert!(nodes.0.signals().recv().now_or_never().is_none());
    assert!(nodes.1.signals().recv().now_or_never().is_none());
    drop((sender, _a, _b, receiver));
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn abort_has_a_time_limit(driver: DefaultDriver) {
    const TIMEOUT: Duration = Duration::from_millis(100);
    let mut config = config(&driver, Role::Source);
    config.timeouts.abort = TIMEOUT;
    let (instance, peer) = establish_with_peer(&driver, config, &capabilities(1)).await;
    let instance = instance.unwrap();
    instance.abort(AbortReason {
        code: 1,
        text: String::new(),
    });
    within(&driver, peer.receive_type(FrameType::ABORT_CUT)).await;
    // The peer aborts, too, but never reports what it sent.
    peer.send(&ControlMessage::Abort { code: 1, text: "" });
    let error = failure(&driver, &instance).await;
    assert!(matches!(*error, FatalError::AbortTimeout(TIMEOUT)));
}

#[async_test]
async fn detection_can_change_at_run_time(driver: DefaultDriver) {
    let config = config(&driver, Role::Source);
    let (instance, _peer) = establish_with_peer(&driver, config, &capabilities(1)).await;
    let instance = instance.unwrap();
    // Let the monitor wait with the default settings.
    idle().await;
    let start = Instant::now();
    instance.set_failure_detection(FAST).unwrap();
    let error = failure(&driver, &instance).await;
    assert!(matches!(*error, FatalError::LivenessTimeout(LIVENESS)));
    // The default is 15 s.
    assert!(Instant::now() - start < Duration::from_secs(4));

    for invalid in [
        FailureDetection {
            ping_interval: Duration::ZERO,
            ..FAST
        },
        FailureDetection {
            progress: Duration::ZERO,
            ..FAST
        },
        FailureDetection {
            ping_interval: FAST.liveness,
            ..FAST
        },
    ] {
        assert!(matches!(
            instance.set_failure_detection(invalid),
            Err(TransportError::InvalidArgument(_))
        ));
        let mut config = support::config(&driver, Role::Source);
        config.timeouts.failure_detection = invalid;
        let backend = LoopbackBackend::pair(&LoopbackConfig::default()).0;
        assert!(matches!(
            TransportInstance::establish(Box::new(backend), config).await,
            Err(SetupError::InvalidConfig(_))
        ));
    }
}

/// The first connection must not end without `GOODBYE`, even if this node has
/// already sent its own.
#[async_test]
async fn connection_must_not_end_without_goodbye(driver: DefaultDriver) {
    let mut config = config(&driver, Role::Source);
    // Larger than the time limit of the test.
    config.timeouts.shutdown = Duration::from_secs(100);
    let (instance, peer) = establish_with_peer(&driver, config, &capabilities(1)).await;
    let mut shutdown = Box::pin(instance.unwrap().shutdown());
    assert!(shutdown.as_mut().now_or_never().is_none());
    within(&driver, peer.receive_type(FrameType::GOODBYE)).await;
    peer.raw.close();
    let Err(TransportError::Failed(error)) = within(&driver, shutdown).await else {
        panic!("shutdown is not complete")
    };
    assert!(matches!(
        &*error,
        FatalError::Backend(BackendError::ConnectionClosed(0))
    ));
}

/// The user can keep buffers longer than the instance.
#[async_test]
async fn buffers_outlive_a_failed_instance(driver: DefaultDriver) {
    let pair = LoopbackBackend::pair(&LoopbackConfig::default());
    let faults = pair.0.faults();
    let (a, b) = within(
        &driver,
        try_establish(
            pair,
            config(&driver, Role::Source),
            config(&driver, Role::Destination),
        ),
    )
    .await;
    let nodes = (a.unwrap(), b.unwrap());
    let (a, b) = within(
        &driver,
        open(&nodes, "channel", window(2, 100), window(2, 100)),
    )
    .await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let _ticket = sender
        .send(Message::new().copy(b"content"), &SendOptions::default())
        .await
        .unwrap();
    let received = within(&driver, receiver.recv()).await.unwrap().unwrap();
    let mut buffer = sender.alloc().await.unwrap();

    faults.disconnect(0);
    for node in [&nodes.0, &nodes.1] {
        failure(&driver, node).await;
    }
    let results = within(&driver, async {
        futures::join!(nodes.0.shutdown(), nodes.1.shutdown())
    })
    .await;
    assert!(results.0.is_err() && results.1.is_err());
    drop((_a, _b, sender, receiver));
    assert_eq!(received.data(), b"content");
    buffer.fill(7);
    assert!(buffer.iter().all(|byte| *byte == 7));
    received.ack();
}

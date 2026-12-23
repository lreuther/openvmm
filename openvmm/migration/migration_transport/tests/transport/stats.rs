// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for statistics.

use crate::support::*;
use futures::FutureExt;
use migration_transport::InstanceConfig;
use migration_transport::LatencyProbes;
use migration_transport::Message;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::ServiceGuarantee;
use migration_transport::ServiceGuarantees;
use migration_transport::SetupError;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use pal_async::DefaultDriver;
use pal_async::async_test;
use pal_async::timer::PolledTimer;
use std::pin::pin;
use std::time::Duration;
use test_with_tracing::test;

const HEADER: u64 = 64;

#[async_test]
async fn channel_statistics_match_the_traffic(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let mut config = window(2, 1000);
    config.receive.response_buffers = Some(1);
    let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let options = SendOptions::default();
    let mut request = Box::pin(sender.request(Message::new().copy(&[0; 10]), &options));
    assert!(request.as_mut().now_or_never().is_none());
    let _ticket = sender
        .send(Message::new().copy(&[0; 1000]), &options)
        .await
        .unwrap();
    // The window is full.
    let mut waiting = Box::pin(sender.send(Message::new(), &options));
    assert!(waiting.as_mut().now_or_never().is_none());
    let stats = sender.stats();
    assert_eq!((stats.messages_sent, stats.content_bytes_sent), (2, 1010));
    assert_eq!((stats.outstanding, stats.window), (2, 2));
    assert_eq!(stats.wire_bytes_sent, 1010 + 2 * HEADER);
    assert_eq!(stats.credit_wait, Duration::ZERO);

    const WAIT: Duration = Duration::from_millis(20);
    PolledTimer::new(&driver).sleep(WAIT).await;
    let received = within(&driver, receiver.recv()).await.unwrap().unwrap();
    received
        .respond(Message::new().copy(&[0; 100]), &options)
        .await
        .unwrap();
    within(&driver, request).await.unwrap().ack();
    let _ticket = within(&driver, waiting).await.unwrap();
    for _ in 0..2 {
        within(&driver, receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .ack_now();
    }
    within(&driver, sender.flush()).await.unwrap();

    let (sent, received) = (sender.stats(), receiver.stats());
    assert_eq!((sent.messages_sent, sent.content_bytes_sent), (3, 1010));
    assert_eq!(sent.outstanding, 0);
    assert_eq!(sent.messages_sent, received.messages_received);
    assert_eq!(sent.content_bytes_sent, received.content_bytes_received);
    assert_eq!(sent.wire_bytes_sent, received.wire_bytes_received);
    // The response counts only as wire bytes.
    assert_eq!(received.wire_bytes_sent, 100 + HEADER);
    assert_eq!(received.wire_bytes_sent, sent.wire_bytes_received);
    assert_eq!((received.messages_sent, sent.messages_received), (0, 0));
    assert!(sent.credit_wait >= WAIT);
    assert_eq!(sent.generation_wait, Duration::ZERO);
    assert_eq!(sent.acks_received, received.acks_sent);
    assert!(sent.acks_received >= 1);

    // A wait for a generation is counted separately.
    sender.end_generation(0).unwrap();
    {
        let mut waiting = pin!(sender.send(Message::new(), &options));
        assert!(waiting.as_mut().now_or_never().is_none());
        PolledTimer::new(&driver).sleep(WAIT).await;
        sender.begin_generation(1).await.unwrap();
        let _ticket = within(&driver, waiting).await.unwrap();
    }
    let stats = sender.stats();
    assert!(stats.generation_wait >= WAIT);
    assert_eq!(stats.credit_wait, sent.credit_wait);

    let stats = nodes.0.stats();
    assert_eq!(stats.channels, 1);
    assert!(stats.buffer_memory > 0);
    assert_eq!(stats.control_delay_bounds, nodes.0.control_delay_bounds());
    let peer = nodes.1.stats();
    idle().await;
    assert!(stats.connections[0].counters.bytes_sent >= sent.wire_bytes_sent);
    assert!(peer.connections[0].counters.bytes_received >= sent.wire_bytes_sent);
    drop((sender, _a, _b, receiver));
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn rates_are_measured_per_interval(driver: DefaultDriver) {
    let configs = [Role::Source, Role::Destination].map(|role| {
        let mut config = config(&driver, role);
        config.timeouts.metrics_interval = Duration::from_millis(100);
        config
    });
    let nodes = establish_with(&driver, configs).await;
    let (a, b) = within(
        &driver,
        open(&nodes, "channel", window(4, 100_000), window(4, 100_000)),
    )
    .await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let send = async {
        for _ in 0..40 {
            let message = Message::new().copy(&[0; 100_000]);
            let _ticket = sender.send(message, &SendOptions::default()).await.unwrap();
            PolledTimer::new(&driver)
                .sleep(Duration::from_millis(10))
                .await;
        }
    };
    let receive = async {
        for _ in 0..40 {
            receiver.recv().await.unwrap().unwrap().ack();
        }
    };
    within(&driver, async { futures::join!(send, receive) }).await;
    // At most 10 MB/s, and less if the computer is busy.
    let range = 200_000..15_000_000;
    let (sent, received) = (sender.stats(), receiver.stats());
    assert!(range.contains(&sent.send_rate), "{sent:?}");
    assert!(range.contains(&received.receive_rate), "{received:?}");
    assert_eq!((sent.receive_rate, received.send_rate), (0, 0));
    let connection = nodes.0.stats().connections[0];
    assert!(range.contains(&connection.send_rate), "{connection:?}");
    drop((sender, _a, _b, receiver));
    shut_down(&driver, nodes).await;
}

async fn establish_with(
    driver: &DefaultDriver,
    [source, destination]: [InstanceConfig; 2],
) -> (TransportInstance, TransportInstance) {
    let pair = LoopbackBackend::pair(&LoopbackConfig::default());
    let (a, b) = within(driver, try_establish(pair, source, destination)).await;
    (a.unwrap(), b.unwrap())
}

/// Round trips are compared with the bounds, given what the environment
/// guarantees.
#[async_test]
async fn probes_measure_round_trips(driver: DefaultDriver) {
    let service = |rate, latency| ServiceGuarantee { rate, latency };
    let interval = Duration::from_millis(1);
    for (guarantee, is_exceeded) in [
        (None, false),
        (Some(service(1, Duration::from_secs(1))), false),
        // No environment is that fast.
        (Some(service(u64::MAX, Duration::ZERO)), true),
    ] {
        let mut configs = [Role::Source, Role::Destination].map(|role| config(&driver, role));
        configs[0].latency_probes = Some(LatencyProbes {
            interval,
            service: guarantee.map(|guarantee| ServiceGuarantees {
                outbound: guarantee,
                inbound: guarantee,
            }),
        });
        let nodes = establish_with(&driver, configs).await;
        within(&driver, async {
            while nodes.0.stats().control_round_trips.count() < 10 {
                PolledTimer::new(&driver).sleep(interval).await;
            }
        })
        .await;
        let stats = nodes.0.stats();
        let trips = &stats.control_round_trips;
        assert!(trips.longest > Duration::ZERO);
        assert!(trips.percentile(50.0) <= trips.longest);
        assert_eq!(stats.control_delay_exceeded > 0, is_exceeded);
        // The other node does not measure.
        assert_eq!(nodes.1.stats().control_round_trips.count(), 0);
        shut_down(&driver, nodes).await;
    }
}

#[async_test]
async fn intervals_must_not_be_zero(driver: DefaultDriver) {
    let mut metrics = config(&driver, Role::Source);
    metrics.timeouts.metrics_interval = Duration::ZERO;
    let mut probes = config(&driver, Role::Source);
    probes.latency_probes = Some(LatencyProbes {
        interval: Duration::ZERO,
        service: None,
    });
    for config in [metrics, probes] {
        let backend = LoopbackBackend::pair(&LoopbackConfig::default()).0;
        assert!(matches!(
            TransportInstance::establish(Box::new(backend), config).await,
            Err(SetupError::InvalidConfig(_))
        ));
    }
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for metrics events.

use crate::support::*;
use migration_transport::LatencyProbes;
use migration_transport::Message;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use pal_async::DefaultDriver;
use pal_async::async_test;
use pal_async::timer::PolledTimer;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use test_with_tracing::test;
use tracing::field::Field;
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::layer::SubscriberExt;

/// The fields of an event.
#[derive(Debug, Clone, Default)]
struct Event {
    attributes: BTreeMap<String, String>,
    values: BTreeMap<String, u64>,
}

impl tracing::field::Visit for Event {
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.values.insert(field.name().into(), value);
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.attributes.insert(field.name().into(), value.into());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        panic!("{field} has the unexpected value {value:?}");
    }
}

/// Collects the metrics events of a thread.
#[derive(Clone, Default)]
struct Events(Arc<Mutex<Vec<Event>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Events {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "migration_transport::metrics" {
            assert_eq!(*event.metadata().level(), tracing::Level::DEBUG);
            let mut fields = Event::default();
            event.record(&mut fields);
            self.0.lock().push(fields);
        }
    }
}

impl Events {
    /// Starts to collect. All tasks of a test use its thread.
    fn collect() -> (Self, DefaultGuard) {
        let events = Self::default();
        let subscriber = tracing_subscriber::registry().with(events.clone());
        (events, tracing::subscriber::set_default(subscriber))
    }

    /// Returns the values of a metric in all events with the attributes.
    fn values(&self, name: &str, attributes: &[(&str, &str)]) -> Vec<u64> {
        let (prefix, name) = name.split_once('.').unwrap();
        let name = format!("{prefix}.migration_transport.{name}");
        let events = self.0.lock();
        events
            .iter()
            .filter(|event| {
                attributes
                    .iter()
                    .all(|(key, value)| event.attributes.get(*key).is_some_and(|v| v == value))
            })
            .filter_map(|event| event.values.get(&name).copied())
            .collect()
    }

    fn sum(&self, name: &str, attributes: &[(&str, &str)]) -> u64 {
        self.values(name, attributes).iter().sum()
    }
}

/// The sum of all events is the total, also when a channel closes between two
/// intervals.
#[async_test]
async fn events_contain_all_changes_once(driver: DefaultDriver) {
    const WAIT: Duration = Duration::from_millis(20);
    for interval in [Duration::from_millis(1), Duration::from_secs(1000)] {
        let (events, _guard) = Events::collect();
        let [a, b] = [Role::Source, Role::Destination].map(|role| {
            let mut config = config(&driver, role);
            config.timeouts.metrics_interval = interval;
            config
        });
        let pair = LoopbackBackend::pair(&LoopbackConfig::default());
        let nodes = within(&driver, try_establish(pair, a, b)).await;
        let nodes = (nodes.0.unwrap(), nodes.1.unwrap());
        let (a, b) = within(&driver, open(&nodes, "used", window(1, 64), window(1, 64))).await;
        let _idle = within(&driver, open(&nodes, "idle", window(1, 64), window(1, 64))).await;
        let ((sender, x), (y, mut receiver)) = (a.split(), b.split());
        let options = SendOptions::default();
        let send = async {
            for _ in 0..4 {
                let content = Message::new().copy(&[1; 64]);
                let _ticket = sender.send(content, &options).await.unwrap();
            }
        };
        let receive = async {
            for _ in 0..4 {
                PolledTimer::new(&driver).sleep(WAIT).await;
                receiver.recv().await.unwrap().unwrap().ack_now();
            }
        };
        within(&driver, async { futures::join!(send, receive) }).await;
        within(&driver, sender.flush()).await.unwrap();
        let (sent, received) = (sender.stats(), receiver.stats());
        drop((sender, x, y, receiver));
        shut_down(&driver, nodes).await;

        let source = [("role", "source"), ("channel", "used"), ("class", "bulk")];
        let destination = [("role", "destination"), ("channel", "used")];
        for (name, attributes, expected) in [
            ("messages_sent", &source[..], sent.messages_sent),
            ("content_bytes_sent", &source, sent.content_bytes_sent),
            ("wire_bytes_sent", &source, sent.wire_bytes_sent),
            ("acks_received", &source, sent.acks_received),
            (
                "messages_received",
                &destination,
                received.messages_received,
            ),
            (
                "wire_bytes_received",
                &destination,
                received.wire_bytes_received,
            ),
        ] {
            let sum = events.sum(&format!("monotonic_counter.{name}"), attributes);
            assert_eq!(sum, expected, "{name}");
            assert_ne!(sum, 0, "{name}");
        }
        // Each send waited for the message before it.
        let waits = events.sum("histogram.credit_wait_us", &source);
        assert!(waits >= 3 * WAIT.as_micros() as u64 * 9 / 10, "{waits}");
        let outstanding = events.values("gauge.outstanding_messages", &source);
        assert_eq!(outstanding.last(), Some(&0));
        if interval < WAIT {
            assert!(outstanding.contains(&1));
        } else {
            assert_eq!(outstanding.len(), 1);
        }
        // Nothing happened on this channel.
        let idle = [("channel", "idle")];
        assert_eq!(events.values("gauge.outstanding_messages", &idle), []);

        // The connections transfer everything.
        let bytes = events.sum(
            "monotonic_counter.connection_bytes_sent",
            &[("role", "source")],
        );
        assert!(bytes > sent.wire_bytes_sent, "{bytes}");
    }
}

#[async_test]
async fn round_trips_are_measurements(driver: DefaultDriver) {
    let (events, _guard) = Events::collect();
    let [mut a, b] = [Role::Source, Role::Destination].map(|role| config(&driver, role));
    a.latency_probes = Some(LatencyProbes {
        interval: Duration::from_millis(1),
        service: None,
    });
    let pair = LoopbackBackend::pair(&LoopbackConfig::default());
    let nodes = within(&driver, try_establish(pair, a, b)).await;
    let nodes = (nodes.0.unwrap(), nodes.1.unwrap());
    let name = "histogram.control_rtt_us";
    let source = [("role", "source")];
    while events.values(name, &source).len() < 3 {
        PolledTimer::new(&driver)
            .sleep(Duration::from_millis(1))
            .await;
    }
    let count = nodes.0.stats().control_round_trips.count();
    assert_eq!(events.values(name, &source).len() as u64, count);
    assert_eq!(events.values(name, &[("role", "destination")]), []);
    shut_down(&driver, nodes).await;
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for the state that an instance shows.

use crate::support::*;
use futures::FutureExt;
use migration_transport::Message;
use migration_transport::SendOptions;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackConfig;
use pal_async::DefaultDriver;
use pal_async::async_test;
use test_with_tracing::test;

/// The result for a part that does not exist.
const NONE: &str = "error (not found)";

/// Returns a part of the state of an instance as text.
fn show(instance: &TransportInstance, path: &str) -> String {
    let node = inspect::InspectionBuilder::new(path)
        .inspect(instance)
        .results();
    format!("{node}").replace('"', "")
}

/// A pending generation shows which channels hold it back, and why.
#[async_test]
async fn a_pending_generation_names_its_dependencies(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let config = window(4, 16);
    let mut senders = Vec::new();
    let mut receivers = Vec::new();
    let mut unused = Vec::new();
    for key in ["not ended", "in flight", "complete", "dependent"] {
        let (a, b) = within(&driver, open(&nodes, key, config, config)).await;
        let ((sender, x), (y, receiver)) = (a.split(), b.split());
        senders.push(sender);
        receivers.push(receiver);
        unused.push((x, y));
    }
    let ids: Vec<_> = senders.iter().map(|sender| sender.id()).collect();
    nodes
        .0
        .set_generation_dependencies(ids[3], &ids[..3])
        .unwrap();
    let options = SendOptions::default();
    for _ in 0..2 {
        let _ticket = senders[1].send(Message::new(), &options).await.unwrap();
    }
    senders[1].end_generation(0).unwrap();
    senders[2].end_generation(0).unwrap();

    let path = format!("channels/{}/pending_generation", ids[3]);
    assert_eq!(show(&nodes.0, &path), NONE);
    let mut barrier = Box::pin(senders[3].begin_generation(1));
    assert!(barrier.as_mut().now_or_never().is_none());
    let shown = show(&nodes.0, &path);
    let expected = format!(
        "{{generation: 1, waits_for: {{\
         {}: {{generation: 0, key: not ended, state: not_ended}}, \
         {}: {{generation: 0, key: in flight, messages: 2, placements: 0, requests: 0, state: in_flight}}\
         }}}}",
        ids[0], ids[1]
    );
    let is_equal = shown.split_whitespace().eq(expected.split_whitespace());
    assert!(is_equal, "{shown}\n{expected}");

    senders[0].end_generation(0).unwrap();
    for _ in 0..2 {
        let message = within(&driver, receivers[1].recv()).await;
        message.unwrap().unwrap().ack_now();
    }
    within(&driver, barrier).await.unwrap();
    assert_eq!(show(&nodes.0, &path), NONE);
    drop((senders, receivers, unused));
    shut_down(&driver, nodes).await;
}

/// All parts of the state can be shown at any time.
#[async_test]
async fn the_state_of_a_busy_instance_is_shown(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let config = window(2, 16);
    let (a, _b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let key = migration_transport::ChannelKey::new("waiting").unwrap();
    let mut opening = Box::pin(nodes.0.open_channel(&key, config));
    assert!(opening.as_mut().now_or_never().is_none());
    let (sender, _receiver) = a.split();
    let options = SendOptions::default();
    let _ticket = sender.send(Message::new(), &options).await.unwrap();
    idle().await;
    let channel = |field: &str| format!("channels/{}/{field}", sender.id());
    let both = |path: &str| (show(&nodes.0, path), show(&nodes.1, path));
    let text = |(a, b): (&str, &str)| (a.to_owned(), b.to_owned());
    assert_eq!(both("phase"), text(("active", "active")));
    assert_eq!(both("role"), text(("Source", "Destination")));
    assert_eq!(both("opening/0"), text(("waiting", NONE)));
    assert_eq!(both("opened_by_peer/0"), text((NONE, "waiting")));
    assert_eq!(both(&channel("send/sent_through")), text(("1", "0")));
    assert_eq!(both(&channel("receive/unprocessed")), text(("0", "1")));
    assert_eq!(both("negotiated/connections"), text(("1", "1")));
    assert_eq!(both("abort"), text((NONE, NONE)));
    nodes.0.abort(migration_transport::AbortReason {
        code: 1,
        text: "test".to_owned(),
    });
    within(&driver, nodes.0.quiesced()).await;
    assert_eq!(show(&nodes.0, "abort/is_complete"), "true");
    // Nothing panics, and nothing locks twice.
    assert!(!show(&nodes.0, "").is_empty());
    drop((opening, sender, _receiver, _b));
    shut_down(&driver, nodes).await;
}

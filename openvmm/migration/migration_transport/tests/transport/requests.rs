// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Requests and responses.

use crate::support;
use crate::support::*;
use futures::FutureExt;
use migration_transport::ABANDONED;
use migration_transport::ChannelConfig;
use migration_transport::Message;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::TrafficClass;
use migration_transport::TransportError;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use pal_async::DefaultDriver;
use pal_async::async_test;
use std::pin::pin;
use test_with_tracing::test;

fn options() -> SendOptions {
    SendOptions::default()
}

fn config(responses: u32) -> ChannelConfig {
    let mut config = window(4, 1000);
    config.receive.response_buffers = Some(responses);
    config
}

#[async_test]
async fn request_has_one_of_four_ends(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let (a, b) = within(&driver, open(&nodes, "channel", config(1), config(1))).await;
    let ((to_b, mut from_b), (to_a, mut from_a)) = (a.split(), b.split());
    let options = options();
    // Either node can send requests.
    for (sender, receiver) in [(&to_b, &mut from_a), (&to_a, &mut from_b)] {
        for end in 0..4 {
            let request = sender.request(Message::new().copy(b"question"), &options);
            let answer = async {
                let request = receiver.recv().await.unwrap().unwrap();
                assert!(request.is_request());
                assert_eq!(request.data(), b"question");
                match end {
                    0 => request
                        .respond(Message::new().copy(b"answer"), &options)
                        .await
                        .unwrap(),
                    1 => request.ack(),
                    2 => request.reject(5),
                    _ => drop(request),
                }
            };
            let (result, ()) = within(&driver, async { futures::join!(request, answer) }).await;
            match (end, result) {
                (0, Ok(response)) => {
                    assert_eq!(response.data(), b"answer");
                    assert!(!response.is_request());
                    response.ack();
                }
                (1, Err(TransportError::NoResponse))
                | (2, Err(TransportError::PeerRejected { code: 5, .. }))
                | (
                    3,
                    Err(TransportError::PeerRejected {
                        code: ABANDONED, ..
                    }),
                ) => {}
                (_, result) => panic!("{end}: {result:?}"),
            }
        }
        // A failed request does not fail the channel.
        within(&driver, sender.flush()).await.unwrap();
    }
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn failed_response_rejects_the_request(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let (a, b) = within(&driver, open(&nodes, "channel", config(1), config(1))).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let message_options = options();
    let request = sender.request(Message::new(), &message_options);
    let answer = async {
        let request = receiver.recv().await.unwrap().unwrap();
        let result = request
            .respond(Message::new().copy(&[0; 1001]), &options())
            .await;
        assert!(matches!(
            result,
            Err(TransportError::MessageTooLarge { .. })
        ));
    };
    let (result, ()) = within(&driver, async { futures::join!(request, answer) }).await;
    assert!(matches!(
        result,
        Err(TransportError::PeerRejected {
            code: ABANDONED,
            ..
        })
    ));
    // Only requests have a response.
    let _ticket = sender.send(Message::new(), &options()).await.unwrap();
    let message = within(&driver, receiver.recv()).await.unwrap().unwrap();
    assert!(matches!(
        message.respond(Message::new(), &options()).await,
        Err(TransportError::InvalidArgument(_))
    ));
    drop(nodes);
}

#[async_test]
async fn responses_do_not_need_credits(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let mut control = window(1, 1000);
    // Control-class channels have two response buffers by default.
    control.class = TrafficClass::Control;
    let (a, b) = within(&driver, open(&nodes, "channel", control, control)).await;
    let ((to_b, _from_b), (to_a, mut from_a)) = (a.split(), b.split());
    let options = options();
    let mut request = pin!(to_b.request(Message::new(), &options));
    assert!(request.as_mut().now_or_never().is_none());
    let received = within(&driver, from_a.recv()).await.unwrap().unwrap();
    // The window for messages to the requester is full.
    let _ticket = to_a.send(Message::new(), &options).await.unwrap();
    assert!(to_a.send(Message::new(), &options).now_or_never().is_none());
    within(
        &driver,
        received.respond(Message::new().copy(b"answer"), &options),
    )
    .await
    .unwrap();
    let response = within(&driver, request).await.unwrap();
    assert_eq!(response.data(), b"answer");
    drop(nodes);
}

#[async_test]
async fn cancelled_request_keeps_its_buffer_until_the_answer(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let (a, b) = within(&driver, open(&nodes, "channel", config(1), config(1))).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let options = options();
    {
        let mut request = pin!(sender.request(Message::new().copy(b"1"), &options));
        assert!(request.as_mut().now_or_never().is_none());
    }
    let first = within(&driver, receiver.recv()).await.unwrap().unwrap();
    let mut second = pin!(sender.request(Message::new().copy(b"2"), &options));
    assert!(second.as_mut().now_or_never().is_none());
    idle().await;
    // The second request waits for the only response buffer.
    assert!(second.as_mut().now_or_never().is_none());
    assert!(receiver.recv().now_or_never().is_none());
    first
        .respond(Message::new().copy(b"late"), &options)
        .await
        .unwrap();
    let answer = async {
        let request = receiver.recv().await.unwrap().unwrap();
        assert_eq!(request.data(), b"2");
        let data = request.data().to_vec();
        request
            .respond(Message::new().copy(&data), &options)
            .await
            .unwrap();
    };
    let (response, ()) = within(&driver, async { futures::join!(second, answer) }).await;
    assert_eq!(response.unwrap().data(), b"2");
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn requests_are_delivered_in_order(driver: DefaultDriver) {
    let loopback = LoopbackConfig {
        connections: 4,
        jitter_seed: Some(3),
        ..Default::default()
    };
    let nodes = within(&driver, establish(&driver, &loopback)).await;
    let mut in_order = config(4);
    in_order.receive.in_order = true;
    let (a, b) = within(&driver, open(&nodes, "channel", in_order, in_order)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let options = options();
    let send = async {
        for round in 0..50u32 {
            // Requests and messages alternate, and three requests overlap.
            let numbers = [4, 5, 7].map(|i| (round * 4 + i - 4).to_le_bytes());
            let [a, b, c] = &numbers;
            let middle = (round * 4 + 2).to_le_bytes();
            let (a, b, ticket, c) = futures::join!(
                sender.request(Message::new().copy(a), &options),
                sender.request(Message::new().copy(b), &options),
                sender.send(Message::new().copy(&middle), &options),
                sender.request(Message::new().copy(c), &options),
            );
            let _ticket = ticket.unwrap();
            for (response, expected) in [a, b, c].into_iter().zip(&numbers) {
                assert_eq!(response.unwrap().data(), expected);
            }
        }
        sender.finish().await.unwrap();
    };
    let receive = async {
        let mut next = 0u32;
        while let Some(message) = receiver.recv().await.unwrap() {
            assert_eq!(message.data(), next.to_le_bytes());
            // The next message waits until this one is settled.
            assert!(receiver.recv().now_or_never().is_none());
            if message.is_request() {
                message
                    .respond(Message::new().copy(&next.to_le_bytes()), &options)
                    .await
                    .unwrap();
            } else {
                message.ack();
            }
            next += 1;
        }
        assert_eq!(next, 200);
    };
    within(&driver, async { futures::join!(send, receive) }).await;
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn finish_and_flush_wait_for_answers(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let (a, b) = within(&driver, open(&nodes, "channel", config(2), config(2))).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let options = options();
    let mut request = pin!(sender.request(Message::new(), &options));
    assert!(request.as_mut().now_or_never().is_none());
    let mut flush = pin!(sender.flush());
    let mut finish = pin!(sender.finish());
    assert!(flush.as_mut().now_or_never().is_none());
    assert!(finish.as_mut().now_or_never().is_none());
    let received = within(&driver, receiver.recv()).await.unwrap().unwrap();
    idle().await;
    assert!(flush.as_mut().now_or_never().is_none());
    assert!(finish.as_mut().now_or_never().is_none());
    received.ack();
    within(&driver, flush).await.unwrap();
    within(&driver, finish).await.unwrap();
    assert!(matches!(
        within(&driver, request).await,
        Err(TransportError::NoResponse)
    ));
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn request_of_a_reset_channel_is_answered(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let (a, b) = within(&driver, open(&nodes, "channel", config(4), config(4))).await;
    let ((to_b, _from_b), (to_a, mut from_a)) = (a.split(), b.split());
    let options = options();
    // One request is delivered, and one is not when the peer resets.
    let mut first = Box::pin(to_b.request(Message::new(), &options));
    let mut second = Box::pin(to_b.request(Message::new(), &options));
    assert!(first.as_mut().now_or_never().is_none());
    assert!(second.as_mut().now_or_never().is_none());
    let held = within(&driver, from_a.recv()).await.unwrap().unwrap();
    idle().await;
    drop((to_a, from_a));
    assert!(matches!(
        within(&driver, second).await,
        Err(TransportError::PeerRejected {
            code: ABANDONED,
            ..
        })
    ));
    // The user of the reset channel can still answer.
    held.respond(Message::new().copy(b"answer"), &options)
        .await
        .unwrap();
    let response = within(&driver, first).await.unwrap();
    assert_eq!(response.data(), b"answer");
    drop(response);
    shut_down(&driver, nodes).await;
}

/// A channel releases its memory even if a status is its last frame.
#[async_test]
async fn last_status_releases_the_channel(driver: DefaultDriver) {
    let mut configs = [Role::Source, Role::Destination].map(|role| support::config(&driver, role));
    for config in &mut configs {
        config.limits.memory_budget = 1024 * 1024;
    }
    let [source, destination] = configs;
    let pair = LoopbackBackend::pair(&LoopbackConfig::default());
    let (a, b) = within(&driver, try_establish(pair, source, destination)).await;
    let nodes = (a.unwrap(), b.unwrap());
    let (a, b) = within(&driver, open(&nodes, "channel", config(1), config(1))).await;
    let (sender, _receiver) = a.split();
    let (_other_sender, mut other_receiver) = b.split();
    let options = SendOptions::default();
    let mut request = Box::pin(sender.request(Message::new(), &options));
    assert!(request.as_mut().now_or_never().is_none());
    let received = within(&driver, other_receiver.recv())
        .await
        .unwrap()
        .unwrap();
    // Everything else ends before the status arrives.
    drop(request);
    drop((sender, _receiver, _other_sender, other_receiver));
    idle().await;
    drop(received);
    idle().await;
    for node in [&nodes.0, &nodes.1] {
        let everything = window(1, 1024 * 1024);
        let key = key("everything");
        assert!(node.open_channel(&key, everything).now_or_never().is_none());
    }
    shut_down(&driver, nodes).await;
}

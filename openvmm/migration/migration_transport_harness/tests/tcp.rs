// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the transport over local TCP connections.

#![forbid(unsafe_code)]

use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::InstanceConfig;
use migration_transport::Message;
use migration_transport::ReceiveConfig;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::Signal;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_harness::establish_tcp;
use pal_async::DefaultDriver;
use pal_async::async_test;
use std::sync::Arc;
use test_with_tracing::test;

const SIZE: usize = 256 * 1024;

async fn establish(
    driver: DefaultDriver,
    connections: u32,
) -> (TransportInstance, TransportInstance) {
    let config = |role| InstanceConfig::new(role, "test");
    establish_tcp(
        Arc::new(driver),
        connections,
        &TcpStreamLimits::default(),
        config(Role::Source),
        config(Role::Destination),
    )
    .await
    .unwrap()
}

/// Messages in both directions, over all connections, with an orderly end.
#[async_test]
async fn transfers_messages_and_closes(driver: DefaultDriver) {
    const MESSAGES: u32 = 200;
    let nodes = establish(driver, 3).await;
    let key = ChannelKey::new("channel").unwrap();
    let mut config = ChannelConfig {
        receive: ReceiveConfig::window(8, SIZE as u32),
        ..Default::default()
    };
    config.receive.in_order = true;
    let content = |i: u32| vec![i as u8; (i as usize * 7919) % SIZE + 4];

    let run = async |node: TransportInstance| {
        let channel = node.open_channel(&key, config).await.unwrap();
        let (sender, mut receiver) = channel.split();
        let send = async {
            for i in 0..MESSAGES {
                let _ticket = sender
                    .send(Message::new().copy(&content(i)), &SendOptions::default())
                    .await
                    .unwrap();
            }
            sender.finish().await.unwrap();
        };
        let receive = async {
            for i in 0..MESSAGES {
                let message = receiver.recv().await.unwrap().unwrap();
                assert_eq!(message.sequence(), u64::from(i) + 1);
                assert!(message.data() == content(i));
                message.ack();
            }
            assert!(receiver.recv().await.unwrap().is_none());
        };
        futures::join!(send, receive);
        node.shutdown().await.unwrap();
    };
    futures::join!(run(nodes.0), run(nodes.1));
}

/// A node that disappears without a goodbye is an error for its peer.
#[async_test]
async fn lost_peer_fails_the_instance(driver: DefaultDriver) {
    let (a, b) = establish(driver, 2).await;
    let mut signals = b.signals();
    drop(a);
    assert!(matches!(signals.recv().await, Some(Signal::Failed { .. })));
    assert!(matches!(b.shutdown().await, Err(TransportError::Failed(_))));
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for instances that use several connections.

#![forbid(unsafe_code)]

use futures::future::Either;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::ConnectionPolicy;
use migration_transport::InstanceConfig;
use migration_transport::Message;
use migration_transport::ReceiveConfig;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::TransportInstance;
use migration_transport_defs::tcp::TcpStreamTerms;
use migration_transport_tcp::TcpBackend;
use pal_async::DefaultDriver;
use pal_async::async_test;
use pal_async::timer::PolledTimer;
use socket2::Socket;
use std::io::Read;
use std::io::Write;
use std::net::Ipv4Addr;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::mpsc;
use std::time::Duration;
use test_with_tracing::test;

const TERMS: TcpStreamTerms = TcpStreamTerms {
    send_backlog: None,
    receive_backlog: None,
};

fn connect() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let a = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    (a, listener.accept().unwrap().0)
}

/// A connection that transfers nothing from its first end to its second one
/// while it is stalled.
struct Relay {
    resume: mpsc::Sender<()>,
}

impl Relay {
    fn new() -> (Self, TcpStream, TcpStream) {
        let ((a, relay_a), (relay_b, b)) = (connect(), connect());
        let (resume, stalled) = mpsc::channel();
        let copy = |mut from: TcpStream, mut to: TcpStream, stalled: Option<mpsc::Receiver<()>>| {
            std::thread::spawn(move || {
                stalled.map(|stalled| stalled.recv());
                let mut buf = vec![0; 1024 * 1024];
                while let Ok(n @ 1..) = from.read(&mut buf) {
                    if to.write_all(&buf[..n]).is_err() {
                        break;
                    }
                }
                let _ = to.shutdown(Shutdown::Write);
            });
        };
        copy(
            relay_a.try_clone().unwrap(),
            relay_b.try_clone().unwrap(),
            Some(stalled),
        );
        copy(relay_b, relay_a, None);
        (Self { resume }, a, b)
    }

    fn resume(&self) {
        self.resume.send(()).unwrap();
    }
}

async fn establish(
    connections: Vec<(TcpStream, TcpStream)>,
    policy: ConnectionPolicy,
) -> (TransportInstance, TransportInstance) {
    let (a, b): (Vec<_>, Vec<_>) = connections
        .into_iter()
        .map(|(a, b)| (Socket::from(a), Socket::from(b)))
        .unzip();
    let establish = |sockets, role| {
        TransportInstance::establish(
            Box::new(TcpBackend::new(sockets, TERMS, policy)),
            InstanceConfig::new(role, "test"),
        )
    };
    futures::try_join!(establish(a, Role::Source), establish(b, Role::Destination)).unwrap()
}

async fn open(nodes: &(TransportInstance, TransportInstance), key: &str) -> (Channel, Channel) {
    let key = ChannelKey::new(key).unwrap();
    let config = ChannelConfig {
        receive: ReceiveConfig::window(64, MESSAGE as u32),
        ..Default::default()
    };
    futures::try_join!(
        nodes.0.open_channel(&key, config),
        nodes.1.open_channel(&key, config)
    )
    .unwrap()
}

const MESSAGE: usize = 1024 * 1024;

/// A connection that makes no progress delays only the messages that it took.
/// All others, also those of the same channel, use the other connection.
#[async_test]
async fn a_stalled_connection_does_not_block_a_channel(driver: DefaultDriver) {
    const COUNT: usize = 60;
    let (relay, a, b) = Relay::new();
    let nodes = establish(vec![connect(), (a, b)], ConnectionPolicy::Shared).await;
    let (a, b) = open(&nodes, "channel").await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let options = SendOptions::default();
    let mut tickets = Vec::new();
    for i in 0..COUNT {
        let content = vec![i as u8; MESSAGE];
        let message = Message::new().copy(&content);
        tickets.push(sender.send(message, &options).await.unwrap());
    }
    // The buffers of the stalled connection hold some messages. The connection
    // can also have taken one that is not complete.
    let mut seen = [false; COUNT];
    let mut receive = async |count| {
        for _ in 0..count {
            let message = receiver.recv().await.unwrap().unwrap();
            let id = message.data()[0];
            assert!(message.data().iter().all(|&byte| byte == id));
            assert!(!std::mem::replace(&mut seen[id as usize], true));
            message.ack();
        }
    };
    let stalled = loop {
        let connections = nodes.0.stats().connections;
        let frames = |index: usize| connections[index].counters.frames_sent;
        let is_blocked = connections[1].counters.is_blocked;
        let missing = COUNT - frames(1) as usize - usize::from(is_blocked);
        // Connection 0 also carries a few control frames.
        if frames(0) as usize >= missing {
            break COUNT - missing;
        }
        PolledTimer::new(&driver)
            .sleep(Duration::from_millis(1))
            .await;
    };
    assert!((1..COUNT / 2).contains(&stalled), "{stalled}");
    receive(COUNT - stalled).await;
    relay.resume();
    receive(stalled).await;
    for ticket in tickets {
        ticket.completed().await.unwrap();
    }
    let stats = nodes.1.stats();
    assert!(stats.connections[1].counters.bytes_received >= (stalled * MESSAGE) as u64);
    drop((sender, _a, _b, receiver));
    futures::try_join!(nodes.0.shutdown(), nodes.1.shutdown()).unwrap();
}

/// With a dedicated connection, control frames and answers do not wait for a
/// connection with bulk data that makes no progress.
#[async_test]
async fn control_frames_pass_a_stalled_bulk_connection(driver: DefaultDriver) {
    let (relay, a, b) = Relay::new();
    let connections = vec![connect(), (a, b)];
    let nodes = establish(connections, ConnectionPolicy::DedicatedControl).await;
    let (a, b) = open(&nodes, "stalled").await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let options = SendOptions::default();
    let content = vec![0; MESSAGE];
    // Send until the send buffers are used up.
    let mut count = 0;
    loop {
        let mut timer = PolledTimer::new(&driver);
        let send = std::pin::pin!(sender.send(Message::new().copy(&content), &options));
        let timeout = std::pin::pin!(timer.sleep(Duration::from_millis(200)));
        match futures::future::select(send, timeout).await {
            Either::Left((ticket, _)) => drop(ticket.unwrap()),
            Either::Right(_) => break,
        }
        count += 1;
    }
    assert!(nodes.0.stats().connections[1].counters.is_blocked);
    // Channels open and close, although no bulk data arrives.
    let mut signals = nodes.1.signals();
    for i in 0..10 {
        let (a, b) = open(&nodes, "other").await;
        futures::try_join!(a.close(), b.close()).unwrap();
        nodes.0.send_signal(i, &[]).unwrap();
        signals.recv().await.unwrap();
    }
    assert_eq!(receiver.stats().messages_received, 0);
    relay.resume();
    for _ in 0..count {
        receiver.recv().await.unwrap().unwrap().ack();
    }
    drop((sender, _a, _b, receiver));
    futures::try_join!(nodes.0.shutdown(), nodes.1.shutdown()).unwrap();
}

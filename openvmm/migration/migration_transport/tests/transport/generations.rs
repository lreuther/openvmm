// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for generations and dependencies between channels.

use crate::support::config;
use crate::support::establish;
use crate::support::idle;
use crate::support::open;
use crate::support::shut_down;
use crate::support::try_establish;
use crate::support::window;
use crate::support::within;
use futures::FutureExt;
use migration_transport::Channel;
use migration_transport::ChannelId;
use migration_transport::ChannelReceiver;
use migration_transport::ChannelSender;
use migration_transport::DependencyError;
use migration_transport::Message;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::SendTicket;
use migration_transport::Threading;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use pal_async::DefaultDriver;
use pal_async::DefaultPool;
use pal_async::async_test;
use pal_async::task::Spawn;
use std::pin::pin;
use test_with_tracing::test;

type Nodes = (TransportInstance, TransportInstance);

/// A channel whose first node sends.
struct Link {
    sender: ChannelSender,
    receiver: ChannelReceiver,
    // Keep the other direction open.
    _other: (ChannelReceiver, ChannelSender),
}

impl Link {
    async fn open(driver: &DefaultDriver, nodes: &Nodes, name: &str) -> Self {
        let mut config = window(8, 100);
        config.receive.response_buffers = Some(1);
        let (a, b): (Channel, Channel) = within(driver, open(nodes, name, config, config)).await;
        let ((sender, other_receiver), (other_sender, receiver)) = (a.split(), b.split());
        Self {
            sender,
            receiver,
            _other: (other_receiver, other_sender),
        }
    }

    async fn send(&self) -> SendTicket {
        self.sender
            .send(Message::new().copy(b"x"), &SendOptions::default())
            .await
            .unwrap()
    }

    /// Processes the next message, and returns its generation.
    async fn receive(&mut self, driver: &DefaultDriver) -> u64 {
        let message = within(driver, self.receiver.recv()).await.unwrap().unwrap();
        let generation = message.generation();
        message.ack_now();
        generation
    }
}

async fn setup(driver: &DefaultDriver, names: [&str; 2]) -> (Nodes, Link, Link) {
    let nodes = within(driver, establish(driver, &LoopbackConfig::default())).await;
    let a = Link::open(driver, &nodes, names[0]).await;
    let b = Link::open(driver, &nodes, names[1]).await;
    (nodes, a, b)
}

/// The hypervisor state of a generation is sent only after the memory of the
/// previous one is processed. The owner of the memory channel learns from the
/// transport when to end its generation.
#[async_test]
async fn state_waits_for_the_memory_of_the_previous_generation(driver: DefaultDriver) {
    let (nodes, mut state, mut memory) = setup(&driver, ["state", "memory"]).await;
    nodes
        .0
        .set_generation_dependencies(state.sender.id(), &[memory.sender.id()])
        .unwrap();
    let mut requests = memory.sender.generation_requests();
    assert_eq!(requests.current(), None);

    let _ticket = state.send().await;
    let _ticket = memory.send().await;
    assert_eq!(state.receive(&driver).await, 0);

    state.sender.end_generation(0).unwrap();
    {
        let mut begin = pin!(state.sender.begin_generation(1));
        assert!(begin.as_mut().now_or_never().is_none());
        // A message that is sent after the call belongs to the new generation.
        let mut send = pin!(state.send());
        assert!(send.as_mut().now_or_never().is_none());

        let request = within(&driver, requests.next()).await.unwrap();
        assert_eq!(
            (request.end_through, request.requested_by),
            (0, state.sender.id())
        );
        assert_eq!(requests.current(), Some(request));
        assert!(requests.next().now_or_never().is_none());

        // The owner still sends a message of the old generation.
        let _ticket = memory.send().await;
        memory.sender.end_generation(0).unwrap();
        idle().await;
        assert!(begin.as_mut().now_or_never().is_none());
        assert_eq!(memory.receive(&driver).await, 0);
        idle().await;
        assert!(begin.as_mut().now_or_never().is_none());
        assert_eq!(memory.receive(&driver).await, 0);
        within(&driver, begin).await.unwrap();
        let _ticket = within(&driver, send).await;
    }
    assert_eq!(state.receive(&driver).await, 1);

    // The memory channel depends on nothing.
    memory.sender.begin_generation(1).await.unwrap();
    let _ticket = memory.send().await;
    assert_eq!(memory.receive(&driver).await, 1);
    drop((state, memory));
    shut_down(&driver, nodes).await;
}

/// Requests of the previous generation must be answered, not only processed.
#[async_test]
async fn barrier_waits_for_answers(driver: DefaultDriver) {
    let (nodes, a, mut b) = setup(&driver, ["a", "b"]).await;
    nodes
        .0
        .set_generation_dependencies(a.sender.id(), &[b.sender.id()])
        .unwrap();
    let options = SendOptions::default();
    let mut request = Box::pin(b.sender.request(Message::new(), &options));
    assert!(request.as_mut().now_or_never().is_none());
    b.sender.end_generation(0).unwrap();
    let mut begin = Box::pin(a.sender.begin_generation(1));
    let message = within(&driver, b.receiver.recv()).await.unwrap().unwrap();
    idle().await;
    assert!(begin.as_mut().now_or_never().is_none());
    message.respond(Message::new(), &options).await.unwrap();
    within(&driver, begin).await.unwrap();
    within(&driver, request).await.unwrap().ack();
    drop((a, b));
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn dependencies_must_not_form_a_cycle(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let mut links = Vec::new();
    for name in ["a", "b", "c", "d"] {
        links.push(Link::open(&driver, &nodes, name).await);
    }
    let [a, b, c, d] = [0, 1, 2, 3].map(|i: usize| links[i].sender.id());
    let set = |channel, on: &[ChannelId]| nodes.0.set_generation_dependencies(channel, on);

    assert_eq!(set(a, &[a]), Err(DependencyError::Cycle));
    // Several paths to one channel are not a cycle.
    set(a, &[b, c]).unwrap();
    set(b, &[d]).unwrap();
    set(c, &[d, d]).unwrap();
    assert_eq!(set(d, &[a]), Err(DependencyError::Cycle));
    assert_eq!(set(d, &[b]), Err(DependencyError::Cycle));
    // The new dependencies replace the old ones.
    set(a, &[]).unwrap();
    set(d, &[a]).unwrap();
    assert_eq!(set(a, &[b]), Err(DependencyError::Cycle));

    let unknown = ChannelId(0x7fff);
    assert_eq!(
        set(a, &[unknown]),
        Err(DependencyError::UnknownChannel(unknown))
    );
    // Channel A has not ended generation 0.
    let mut begin = Box::pin(links[3].sender.begin_generation(1));
    assert!(begin.as_mut().now_or_never().is_none());
    assert_eq!(set(d, &[]), Err(DependencyError::BarrierPending));
    drop(begin);
    set(d, &[]).unwrap();
    drop(links);
    shut_down(&driver, nodes).await;
}

/// A dropped future withdraws the barrier. The request that it caused stays
/// valid.
#[async_test]
async fn barrier_can_be_withdrawn(driver: DefaultDriver) {
    let (nodes, mut a, b) = setup(&driver, ["a", "b"]).await;
    nodes
        .0
        .set_generation_dependencies(a.sender.id(), &[b.sender.id()])
        .unwrap();
    let options = SendOptions::default();
    let mut send = Box::pin(a.sender.send(Message::new(), &options));
    {
        let mut begin = pin!(a.sender.begin_generation(3));
        assert!(begin.as_mut().now_or_never().is_none());
        assert!(send.as_mut().now_or_never().is_none());
        assert!(matches!(
            a.sender.begin_generation(4).await,
            Err(TransportError::InvalidArgument(_))
        ));
    }
    assert!(matches!(
        within(&driver, send).await,
        Err(TransportError::Cancelled)
    ));
    let request = b.sender.generation_requests().next().await.unwrap();
    assert_eq!(request.end_through, 2);

    // Generations 0 to 2 are ended.
    assert!(matches!(
        a.sender.begin_generation(2).await,
        Err(TransportError::InvalidArgument(_))
    ));
    let mut send = Box::pin(a.send());
    assert!(send.as_mut().now_or_never().is_none());
    b.sender.end_generation(2).unwrap();
    // No request for a generation that is ended already.
    let mut requests = b.sender.generation_requests();
    within(&driver, a.sender.begin_generation(3)).await.unwrap();
    assert_eq!(requests.next().await.unwrap().end_through, 2);
    assert!(requests.next().now_or_never().is_none());
    let _ticket = within(&driver, send).await;
    assert_eq!(a.receive(&driver).await, 3);
    drop((a, b));
    shut_down(&driver, nodes).await;
}

/// A channel that is closed gracefully has ended all generations, now and
/// later.
#[async_test]
async fn closed_dependency_has_ended_all_generations(driver: DefaultDriver) {
    let (nodes, a, mut b) = setup(&driver, ["a", "b"]).await;
    nodes
        .0
        .set_generation_dependencies(a.sender.id(), &[b.sender.id()])
        .unwrap();
    let _ticket = b.send().await;
    {
        let mut begin = pin!(a.sender.begin_generation(1));
        assert!(begin.as_mut().now_or_never().is_none());
        let mut finish = pin!(b.sender.finish());
        assert!(finish.as_mut().now_or_never().is_none());
        idle().await;
        assert!(begin.as_mut().now_or_never().is_none());
        let message = within(&driver, b.receiver.recv()).await.unwrap().unwrap();
        message.ack_now();
        within(&driver, async { futures::try_join!(begin, finish) })
            .await
            .unwrap();
    }
    assert!(matches!(
        b.sender.end_generation(1),
        Err(TransportError::ChannelClosed)
    ));
    a.sender.begin_generation(2).await.unwrap();
    drop(b);
    a.sender.begin_generation(3).await.unwrap();
    drop(a);
    shut_down(&driver, nodes).await;
}

/// If a dependency or the channel itself fails, all waits end.
#[async_test]
async fn failure_ends_all_waits(driver: DefaultDriver) {
    #[derive(Debug, Copy, Clone, PartialEq)]
    enum Failure {
        DependencyReset,
        DependencyRejected,
        Closed,
        Instance,
    }
    for failure in [
        Failure::DependencyReset,
        Failure::DependencyRejected,
        Failure::Closed,
        Failure::Instance,
    ] {
        let (nodes, a, b) = setup(&driver, ["a", "b"]).await;
        nodes
            .0
            .set_generation_dependencies(a.sender.id(), &[b.sender.id()])
            .unwrap();
        let _ticket = b.send().await;
        let mut requests = b.sender.generation_requests();
        let options = SendOptions::default();
        let mut begin = Box::pin(a.sender.begin_generation(1));
        assert!(begin.as_mut().now_or_never().is_none());
        let mut send = Box::pin(a.sender.send(Message::new(), &options));
        assert!(send.as_mut().now_or_never().is_none());
        assert_eq!(requests.next().await.unwrap().end_through, 0);
        let mut next = Box::pin(requests.next());
        assert!(next.as_mut().now_or_never().is_none());

        let mut nodes = Some(nodes);
        let mut b = Some(b);
        match failure {
            Failure::DependencyReset => b = None,
            Failure::DependencyRejected => {
                let b = b.as_mut().unwrap();
                let message = within(&driver, b.receiver.recv()).await.unwrap().unwrap();
                message.reject(5);
            }
            Failure::Closed => a.sender.finish().await.unwrap(),
            Failure::Instance => nodes = None,
        }
        let result = within(&driver, begin.as_mut()).await;
        let expected = match failure {
            Failure::DependencyReset => matches!(result, Err(TransportError::ChannelReset)),
            Failure::DependencyRejected => {
                matches!(result, Err(TransportError::PeerRejected { code: 5, .. }))
            }
            Failure::Closed => matches!(result, Err(TransportError::ChannelClosed)),
            Failure::Instance => matches!(result, Err(TransportError::Failed(_))),
        };
        assert!(expected, "{failure:?}: {result:?}");
        drop(begin);
        assert!(within(&driver, send).await.is_err());
        if failure == Failure::Closed {
            // The dependency itself still works.
            assert!(next.as_mut().now_or_never().is_none());
        } else {
            assert!(within(&driver, next.as_mut()).await.is_err());
        }
        drop(next);
        drop((a, b));
        if let Some(nodes) = nodes {
            shut_down(&driver, nodes).await;
        }
    }
}

/// Several threads send while another one starts generations. The receiver of
/// the transport checks that the generations match the sequence.
#[async_test]
async fn generations_change_while_threads_send(driver: DefaultDriver) {
    const GENERATIONS: u64 = 200;
    let nodes = {
        let threaded = |role| {
            let mut config = config(&driver, role);
            config.threading = Threading::Dedicated;
            config
        };
        let loopback = LoopbackBackend::pair(&LoopbackConfig {
            connections: 3,
            ..Default::default()
        });
        let (a, b) = within(
            &driver,
            try_establish(
                loopback,
                threaded(Role::Source),
                threaded(Role::Destination),
            ),
        )
        .await;
        (a.unwrap(), b.unwrap())
    };
    let mut link = Link::open(&driver, &nodes, "channel").await;
    let mut tasks = Vec::new();
    for _ in 0..3 {
        let (_thread, thread_driver) = DefaultPool::spawn_on_thread("sender");
        let sender = link.sender.clone();
        tasks.push(thread_driver.spawn("sender", async move {
            let mut count = 0u64;
            loop {
                match sender.send(Message::new(), &SendOptions::default()).await {
                    Ok(_ticket) => count += 1,
                    Err(TransportError::ChannelClosed) => return count,
                    Err(error) => panic!("{error:?}"),
                }
            }
        }));
    }
    let change = async {
        for generation in 1..=GENERATIONS {
            if generation % 2 == 0 {
                link.sender.end_generation(generation - 1).unwrap();
                // Every message before the end is counted.
                link.sender.flush().await.unwrap();
            }
            link.sender.begin_generation(generation).await.unwrap();
            let options = SendOptions::default();
            let _ticket = link.sender.send(Message::new(), &options).await.unwrap();
        }
        link.sender.finish().await.unwrap();
    };
    let receive = async {
        let (mut count, mut last) = (0, 0);
        while let Some(message) = link.receiver.recv().await.unwrap() {
            count += 1;
            last = last.max(message.generation());
            message.ack();
        }
        (count, last)
    };
    let ((), (received, last)) = within(&driver, async { futures::join!(change, receive) }).await;
    let mut sent = GENERATIONS;
    for task in tasks {
        sent += task.await;
    }
    assert_eq!(received, sent);
    assert_eq!(last, GENERATIONS);
    drop(link);
    shut_down(&driver, nodes).await;
}

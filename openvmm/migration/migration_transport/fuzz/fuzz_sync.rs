// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Compares two connected instances with a simple model.
//!
//! - Each message is delivered at most once, and in order if requested.
//! - Nothing completes before the receiver settled what it depends on.
//! - Guest memory is visible when its placement, a flush or its own message says
//!   so.
//! - Everything completes in the end, whether the instances fail or not.

#![cfg_attr(all(target_os = "linux", target_env = "gnu"), no_main)]

use arbitrary::Arbitrary;
use futures::FutureExt;
use guestmem::GuestMemory;
use migration_transport::AbortReason;
use migration_transport::BlockSize;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::ChannelReceiver;
use migration_transport::ChannelSender;
use migration_transport::CompressionOverride;
use migration_transport::CompressionPolicy;
use migration_transport::GuestMemoryMode;
use migration_transport::GuestRange;
use migration_transport::InstanceConfig;
use migration_transport::Message;
use migration_transport::PlacementOrdering;
use migration_transport::ReceiveConfig;
use migration_transport::ReceivedMessage;
use migration_transport::Role;
use migration_transport::SendConfig;
use migration_transport::SendOptions;
use migration_transport::Threading;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport::buffer::BufferClass;
use migration_transport::buffer::BufferUsage;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_loopback::PlacementProfile;
use pal_async::DefaultDriver;
use pal_async::DefaultPool;
use pal_async::task::Spawn;
use pal_async::task::Task;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use xtask_fuzz::fuzz_target;

const CHANNELS: usize = 3;

/// The number of directions. Each node sends on each channel.
const LINKS: usize = 2 * CHANNELS;

/// The size of the guest memory, in pages. The page 0 is not used.
const PAGES: u64 = 64;

const PAGE: u64 = 4096;

/// The number of rounds until all tasks must be complete. Random delays need
/// more than one.
const ROUNDS: usize = 2000;

#[derive(Debug, Arbitrary)]
struct Input {
    #[arbitrary(with = |u: &mut arbitrary::Unstructured<'_>| u.int_in_range(1..=3))]
    connections: u32,
    jitter: Option<u8>,
    compression: bool,
    /// Uses a backend that places guest memory, with or without an order.
    placement: Option<bool>,
    windows: [Window; LINKS],
    /// The dependencies between the channels of each node.
    dependencies: Vec<(LinkId, Vec<LinkId>)>,
    actions: Vec<Action>,
    /// The instances fail instead of ending gracefully.
    fail: bool,
}

#[derive(Debug, Copy, Clone, Arbitrary)]
struct Window {
    #[arbitrary(with = |u: &mut arbitrary::Unstructured<'_>| u.int_in_range(1..=4))]
    count: u32,
    in_order: bool,
}

/// A direction. The even ones belong to the first node.
#[derive(Debug, Copy, Clone, Arbitrary)]
struct LinkId(
    #[arbitrary(with = |u: &mut arbitrary::Unstructured<'_>| u.int_in_range(0..=LINKS - 1))] usize,
);

#[derive(Debug, Arbitrary)]
enum Action {
    Send(LinkId),
    /// Places a page of guest memory, with or without a message.
    Place {
        link: LinkId,
        with_message: bool,
    },
    Request(LinkId),
    /// Settles a message that the receiver holds.
    Settle {
        link: LinkId,
        message: u8,
        how: u8,
    },
    Flush(LinkId),
    /// Starts one of the next generations.
    Begin {
        link: LinkId,
        skip: u8,
    },
    End {
        link: LinkId,
        skip: u8,
    },
    /// Stops waiting for an operation.
    Cancel(u8),
    Finish(LinkId),
    DropSender(LinkId),
    Abort(bool),
    Disconnect(u8),
    /// Lets the instances run for some steps.
    Run(u8),
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum State {
    Sent,
    Delivered,
    Acknowledged,
    Answered,
    Rejected,
}

/// What the model knows about a direction.
struct LinkModel {
    in_order: bool,
    /// The messages by their ID.
    messages: HashMap<u64, State>,
    /// The generation of each delivered message, by its sequence number.
    generations: Vec<(u64, u64)>,
    last_sequence: u64,
    held: Vec<(u64, ReceivedMessage)>,
    /// The messages that also place the page with their ID.
    placing: HashSet<u64>,
    /// The pages whose placement started.
    started: Vec<u64>,
    /// The generations that ended, and how many placements started before.
    ended: Vec<(u64, usize)>,
}

impl LinkModel {
    fn end_generation(&mut self, generation: u64) {
        if self.ended.last().is_none_or(|(last, _)| *last < generation) {
            self.ended.push((generation, self.started.len()));
        }
    }

    /// Returns the pages that belong to an ended generation, or to one before
    /// it.
    fn started_through(&self, generation: u64) -> &[u64] {
        let end = self.ended.iter().find(|(ended, _)| *ended >= generation);
        // A closed channel has ended all generations.
        &self.started[..end.map_or(self.started.len(), |(_, count)| *count)]
    }
}

struct Shared {
    links: Vec<Mutex<LinkModel>>,
    dependencies: Vec<Vec<usize>>,
    /// The guest memory of both nodes.
    memories: [GuestMemory; 2],
}

impl Shared {
    /// Checks that the peer of `link` has the page `page`.
    fn check_placed(&self, link: usize, page: u64) {
        let value: u64 = self.memories[1 - link % 2].read_plain(page * PAGE).unwrap();
        assert_eq!(value, page, "guest memory is not visible");
    }

    fn state(&self, link: usize, id: u64) -> State {
        self.links[link].lock().messages[&id]
    }

    /// Processes the messages of a direction.
    async fn receive(&self, link: usize, mut receiver: ChannelReceiver) {
        while let Ok(Some(message)) = receiver.recv().await {
            let id = u64::from_le_bytes(message.data().try_into().expect("content is intact"));
            if self.links[link].lock().placing.contains(&id) {
                self.check_placed(link, id);
            }
            let mut model = self.links[link].lock();
            let previous = model.messages.insert(id, State::Delivered);
            assert_eq!(previous, Some(State::Sent), "message is delivered twice");
            if model.in_order {
                assert_eq!(message.sequence(), model.last_sequence + 1);
                assert!(model.held.is_empty(), "previous message is not settled");
            }
            model.last_sequence = message.sequence();
            for &(sequence, generation) in &model.generations {
                assert_eq!(
                    sequence < message.sequence(),
                    generation < message.generation()
                        || (generation == message.generation() && sequence < message.sequence())
                );
            }
            let position = (message.sequence(), message.generation());
            model.generations.push(position);
            model.held.push((id, message));
        }
    }

    /// Settles a held message, and records it before the peer can know.
    fn settle(&self, link: usize, index: usize, how: u8) {
        let (id, message) = {
            let mut model = self.links[link].lock();
            if index >= model.held.len() {
                return;
            }
            let (id, message) = model.held.remove(index);
            let state = match how % 8 {
                0..5 => State::Acknowledged,
                5 | 6 if message.is_request() => State::Answered,
                5 | 6 => State::Acknowledged,
                _ => State::Rejected,
            };
            model.messages.insert(id, state);
            (id, message)
        };
        match self.state(link, id) {
            State::Acknowledged => message.ack(),
            State::Answered => {
                let options = SendOptions::default();
                let result = message.respond(Message::new(), &options).now_or_never();
                assert!(result.is_some(), "an answer has to wait");
            }
            _ => message.reject(1),
        }
    }
}

struct Fuzzer {
    driver: DefaultDriver,
    shared: Arc<Shared>,
    senders: Vec<Option<ChannelSender>>,
    next_id: u64,
    places_memory: bool,
    /// The operations that wait, and their directions.
    tasks: Vec<(usize, Task<()>)>,
}

impl Fuzzer {
    fn spawn(&mut self, link: usize, operation: impl Future<Output = ()> + Send + 'static) {
        let task = self.driver.spawn("operation", operation);
        self.tasks.push((link, task));
    }

    /// Returns the ID and the content of a new message.
    fn new_message(&mut self, link: usize) -> (u64, [u8; 8]) {
        self.next_id += 1;
        let mut model = self.shared.links[link].lock();
        model.messages.insert(self.next_id, State::Sent);
        (self.next_id, self.next_id.to_le_bytes())
    }

    fn act(&mut self, nodes: &[TransportInstance; 2], action: &Action) {
        let shared = self.shared.clone();
        let sender = |link: LinkId| Some((link.0, self.senders[link.0].clone()?));
        match *action {
            Action::Send(link) => {
                let Some((link, sender)) = sender(link) else {
                    return;
                };
                let (id, content) = self.new_message(link);
                self.spawn(link, async move {
                    let message = Message::new().copy(&content);
                    let options = SendOptions::default();
                    let Ok(ticket) = sender.send(message, &options).await else {
                        return;
                    };
                    drop(sender);
                    if ticket.completed().await.is_ok() {
                        assert_eq!(shared.state(link, id), State::Acknowledged);
                    }
                });
            }
            Action::Place { link, with_message } => {
                let Some((link, sender)) = sender(link) else {
                    return;
                };
                if !self.places_memory || self.next_id >= PAGES - 1 {
                    return;
                }
                self.next_id += 1;
                let id = self.next_id;
                shared.memories[link % 2]
                    .write_plain(id * PAGE, &id)
                    .unwrap();
                if with_message {
                    let mut model = shared.links[link].lock();
                    model.messages.insert(id, State::Sent);
                    model.placing.insert(id);
                }
                self.spawn(link, async move {
                    let content = id.to_le_bytes();
                    let mut message = Message::new().guest_range(GuestRange {
                        gpa: id * PAGE,
                        len: PAGE,
                    });
                    if with_message {
                        message = message.copy(&content);
                    }
                    let options = SendOptions::default();
                    let Ok(ticket) = sender.send(message, &options).await else {
                        return;
                    };
                    shared.links[link].lock().started.push(id);
                    if ticket.completed().await.is_ok() {
                        shared.check_placed(link, id);
                    }
                });
            }
            Action::Flush(link) => {
                let Some((link, sender)) = sender(link) else {
                    return;
                };
                self.spawn(link, async move {
                    let started = shared.links[link].lock().started.clone();
                    if sender.flush().await.is_ok() {
                        for page in started {
                            shared.check_placed(link, page);
                        }
                    }
                });
            }
            Action::Request(link) => {
                let Some((link, sender)) = sender(link) else {
                    return;
                };
                let (id, content) = self.new_message(link);
                self.spawn(link, async move {
                    let message = Message::new().copy(&content);
                    let options = SendOptions::default();
                    let expected = match sender.request(message, &options).await {
                        Ok(_) => State::Answered,
                        Err(TransportError::NoResponse) => State::Acknowledged,
                        Err(TransportError::PeerRejected { code: 1, .. }) => State::Rejected,
                        Err(_) => return,
                    };
                    let actual = shared.state(link, id);
                    // Another message can have been rejected.
                    assert!(actual == expected || expected == State::Rejected);
                });
            }
            Action::Settle { link, message, how } => {
                shared.settle(link.0, message as usize, how);
            }
            Action::Begin { link, skip } => {
                let Some((link, sender)) = sender(link) else {
                    return;
                };
                let generation = self.next_generation(link, skip);
                self.spawn(link, async move {
                    shared.links[link].lock().end_generation(generation - 1);
                    if sender.begin_generation(generation).await.is_err() {
                        return;
                    }
                    for &dependency in &shared.dependencies[link] {
                        let model = shared.links[dependency].lock();
                        // Each earlier message that arrived is settled. Later
                        // ones have a higher generation.
                        for (_, message) in &model.held {
                            assert!(message.generation() >= generation);
                        }
                        for page in model.started_through(generation - 1) {
                            shared.check_placed(dependency, *page);
                        }
                    }
                });
            }
            Action::End { link, skip } => {
                let generation = self.next_generation(link.0, skip);
                if let Some(sender) = &self.senders[link.0] {
                    shared.links[link.0].lock().end_generation(generation - 1);
                    let _ = sender.end_generation(generation - 1);
                }
            }
            Action::Cancel(index) => {
                if !self.tasks.is_empty() {
                    let index = index as usize % self.tasks.len();
                    drop(self.tasks.swap_remove(index));
                }
            }
            Action::Finish(link) => {
                let Some((link, sender)) = sender(link) else {
                    return;
                };
                self.spawn(link, async move {
                    let _ = sender.finish().await;
                });
            }
            Action::DropSender(link) => {
                // A send can wait for a generation that only another handle of
                // the sender could start.
                self.tasks.retain(|(task, _)| *task != link.0);
                self.senders[link.0] = None;
            }
            Action::Abort(node) => nodes[usize::from(node)].abort(AbortReason {
                code: 1,
                text: String::new(),
            }),
            Action::Disconnect(_) | Action::Run(_) => unreachable!(),
        }
    }

    /// Returns a generation that is probably valid.
    fn next_generation(&self, link: usize, skip: u8) -> u64 {
        let last = self.shared.links[link]
            .lock()
            .generations
            .iter()
            .map(|(_, generation)| *generation)
            .max();
        last.unwrap_or(0) + 1 + u64::from(skip % 4)
    }
}

/// Lets all tasks that are ready run once.
async fn step() {
    let mut yielded = false;
    poll_fn(|cx| {
        if std::mem::replace(&mut yielded, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

async fn run_case(driver: DefaultDriver, input: Input) {
    let loopback = LoopbackConfig {
        connections: input.connections,
        jitter_seed: input.jitter.map(Into::into),
        placement: input.placement.map(|is_ordered| PlacementProfile {
            ordering: if is_ordered {
                PlacementOrdering::OrderedWithFrames
            } else {
                PlacementOrdering::Unordered
            },
            max_placements: 2,
            link_encryption: None,
        }),
        ..Default::default()
    };
    let (a, b) = LoopbackBackend::pair(&loopback);
    let faults = a.faults();
    let memories = [0, 1].map(|_| GuestMemory::allocate((PAGES * PAGE) as usize));
    let config = |role| {
        let mut config = InstanceConfig::new(role, "fuzz");
        config.guest_memory = Some(memories[usize::from(role == Role::Destination)].clone());
        if input.placement.is_some() {
            config.limits.control_buffers = 4;
            let usages = [
                BufferUsage::Send,
                BufferUsage::Receive,
                BufferUsage::Response,
                BufferUsage::Terminal,
            ];
            config.buffer_reservations = usages
                .map(|usage| BufferClass {
                    buffer_size: 8,
                    count: 24,
                    usage,
                })
                .into();
        }
        config.threading = Threading::OnDriver(Arc::new(driver.clone()));
        if input.compression {
            // One message at a time can have memory.
            config.limits.max_message_size = BlockSize::MIN.get();
            config.limits.codec_pool_bytes = 40 * 1024;
            config.compression = CompressionPolicy::Lz4 {
                block_size: BlockSize::MIN,
                required: true,
            };
        }
        config
    };
    let (a, b) = futures::try_join!(
        TransportInstance::establish(Box::new(a), config(Role::Source)),
        TransportInstance::establish(Box::new(b), config(Role::Destination)),
    )
    .unwrap();
    let nodes = [a, b];

    let mut ends: Vec<Channel> = Vec::new();
    for channel in 0..CHANNELS {
        // The receive side of a node belongs to the direction of the other one.
        let config = |node: usize| {
            let window = input.windows[2 * channel + 1 - node];
            let mut receive = ReceiveConfig::window(window.count, 8);
            receive.in_order = window.in_order;
            receive.response_buffers = Some(1);
            // The fuzzer does not wait for timers.
            receive.ack.max_delay = Duration::ZERO;
            ChannelConfig {
                receive,
                send: SendConfig {
                    compression: CompressionOverride::On,
                    ..SendConfig::buffers(8)
                },
                guest_memory: match input.placement {
                    Some(_) => GuestMemoryMode::DirectPlacement,
                    None => GuestMemoryMode::None,
                },
                ..Default::default()
            }
        };
        let key = ChannelKey::new(&format!("{channel}")).unwrap();
        let (a, b) = futures::try_join!(
            nodes[0].open_channel(&key, config(0)),
            nodes[1].open_channel(&key, config(1)),
        )
        .unwrap();
        ends.extend([a, b]);
    }
    let mut dependencies = vec![Vec::new(); LINKS];
    for (link, on) in &input.dependencies {
        // Dependencies relate the channels of one node.
        let on: Vec<_> = on.iter().map(|id| id.0 / 2 * 2 + link.0 % 2).collect();
        let ids: Vec<_> = on.iter().map(|&link| ends[link].id()).collect();
        let node = &nodes[link.0 % 2];
        if node
            .set_generation_dependencies(ends[link.0].id(), &ids)
            .is_ok()
        {
            dependencies[link.0] = on;
        }
    }

    let links = (0..LINKS).map(|link| {
        Mutex::new(LinkModel {
            in_order: input.windows[link].in_order,
            messages: HashMap::new(),
            generations: Vec::new(),
            last_sequence: 0,
            held: Vec::new(),
            placing: HashSet::new(),
            started: Vec::new(),
            ended: Vec::new(),
        })
    });
    let shared = Arc::new(Shared {
        links: links.collect(),
        dependencies,
        memories: memories.clone(),
    });
    let mut senders = Vec::new();
    let mut tasks = Vec::new();
    for (end, channel) in ends.into_iter().enumerate() {
        let (sender, receiver) = channel.split();
        senders.push(Some(sender));
        // The other node sends to this receiver.
        let (shared, link) = (shared.clone(), end ^ 1);
        tasks.push(driver.spawn("receive", async move {
            shared.receive(link, receiver).await;
        }));
    }
    let receivers = tasks.len();
    let mut fuzzer = Fuzzer {
        driver: driver.clone(),
        shared: shared.clone(),
        senders,
        next_id: 0,
        places_memory: input.placement.is_some(),
        tasks: Vec::new(),
    };
    for action in &input.actions {
        match action {
            Action::Run(steps) => {
                for _ in 0..*steps {
                    step().await;
                }
            }
            Action::Disconnect(connection) => {
                faults.disconnect(u32::from(*connection) % input.connections);
            }
            action => fuzzer.act(&nodes, action),
        }
    }

    // Everything must come to an end.
    let mut nodes = Some(nodes);
    let mut ending = VecDeque::new();
    if input.fail {
        nodes = None;
    } else {
        for sender in fuzzer.senders.iter_mut().filter_map(Option::take) {
            ending.push_back(driver.spawn("finish", async move {
                let _ = sender.finish().await;
            }));
        }
    }
    tasks.extend(fuzzer.tasks.drain(..).map(|(_, task)| task));
    assert!(tasks.len() >= receivers);
    drop(fuzzer);
    tasks.extend(ending);
    let settle = || (0..LINKS).for_each(|link| shared.settle(link, 0, 0));
    for _ in 0..ROUNDS {
        settle();
        tasks.retain_mut(|task| task.now_or_never().is_none());
        if tasks.is_empty() {
            break;
        }
        step().await;
    }
    assert!(tasks.is_empty(), "{} operations did not end", tasks.len());
    if let Some([a, b]) = nodes {
        let mut shutdown = Box::pin(async { futures::join!(a.shutdown(), b.shutdown()) });
        for _ in 0..ROUNDS {
            if shutdown.as_mut().now_or_never().is_some() {
                return;
            }
            // Without a sender, no task waits until its messages are settled.
            settle();
            step().await;
        }
        panic!("the instances did not end");
    }
}

fn do_fuzz(input: Input) {
    DefaultPool::run_with(async |driver| run_case(driver, input).await)
}

fuzz_target!(|input: Input| {
    xtask_fuzz::init_tracing_if_repro();
    do_fuzz(input)
});

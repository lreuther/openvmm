// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Sends arbitrary and almost valid frames to an instance while its user works
//! with channels.
//!
//! The instance must not panic, and all operations must end when it does.

#![cfg_attr(all(target_os = "linux", target_env = "gnu"), no_main)]

use arbitrary::Arbitrary;
use futures::FutureExt;
use migration_transport::AbortReason;
use migration_transport::AbortScope;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::ChannelSender;
use migration_transport::CompressionOverride;
use migration_transport::CompressionPolicy;
use migration_transport::ConnectionPolicy;
use migration_transport::InstanceConfig;
use migration_transport::Message;
use migration_transport::ReceiveConfig;
use migration_transport::ReceivedMessage;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::Threading;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_loopback::RawPeer;
use migration_transport_protocol::MAX_CONTROL_PAYLOAD;
use migration_transport_protocol::block::BlockEntry;
use migration_transport_protocol::block::BlockSize;
use migration_transport_protocol::block::CompressionHeader;
use migration_transport_protocol::capability::Capability;
use migration_transport_protocol::capability::ControlPath;
use migration_transport_protocol::capability::OfferedCapability;
use migration_transport_protocol::capability::ProtectionPolicy;
use migration_transport_protocol::capability::encode_capabilities;
use migration_transport_protocol::control::AbortCutEntry;
use migration_transport_protocol::control::AckEntry;
use migration_transport_protocol::control::ChannelAgreement;
use migration_transport_protocol::control::ChannelProtection;
use migration_transport_protocol::control::CloseMode;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::GuestMemoryMode;
use migration_transport_protocol::control::ReceiveParameters;
use migration_transport_protocol::control::RejectReason;
use migration_transport_protocol::control::TrafficClass;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameFlags;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::DefaultPool;
use pal_async::task::Spawn;
use pal_async::task::Task;
use parking_lot::Mutex;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use xtask_fuzz::fuzz_target;
use zerocopy::FromZeros;
use zerocopy::IntoBytes;

const CONNECTIONS: u32 = 2;
const BUFFER_SIZE: u32 = 64;

#[derive(Debug, Arbitrary)]
struct Input<'a> {
    /// Sends arbitrary bytes instead of a valid start of the protocol.
    skip_setup: bool,
    /// Both nodes offer compression.
    compression: bool,
    actions: Vec<Action<'a>>,
}

/// A small number, so that the values of different actions often match.
#[derive(Debug, Copy, Clone, Arbitrary)]
struct Small(#[arbitrary(with = |u: &mut arbitrary::Unstructured<'_>| u.int_in_range(0..=6))] u8);

/// The ID of a channel of either node.
#[derive(Debug, Copy, Clone, Arbitrary)]
struct Id {
    of_peer: bool,
    index: Small,
}

impl Id {
    fn get(self) -> u32 {
        u32::from(self.index.0) | if self.of_peer { 1 << 31 } else { 0 }
    }
}

#[derive(Debug, Arbitrary)]
enum Action<'a> {
    /// A frame of the peer without any structure.
    Frame {
        connection: bool,
        header: [u8; 64],
        extensions: &'a [u8],
        payload: &'a [u8],
    },
    /// A frame with one compressed block.
    Compressed {
        connection: bool,
        id: Id,
        is_request: bool,
        sequence: Small,
        len: Small,
        kind: Small,
        encoded: &'a [u8],
    },
    /// A control frame with the right sequence number.
    Control {
        frame_type: u8,
        payload: &'a [u8],
    },
    Open {
        id: Id,
        key: Small,
        receive: Receive,
        is_exempt: bool,
    },
    Accept {
        id: Id,
        receive: Receive,
        is_exempt: bool,
    },
    Reject {
        id: Id,
        reason: Small,
    },
    Close {
        id: Id,
        is_reset: bool,
        transmitted: Small,
    },
    Error {
        id: Id,
        sequence: Small,
    },
    Ack {
        id: Id,
        through: Small,
    },
    Abort,
    AbortCut {
        last: bool,
        entries: Vec<(Id, Small, Small)>,
    },
    Goodbye,
    /// A data, request or terminal frame.
    Message {
        connection: bool,
        id: Id,
        kind: Small,
        sequence: Small,
        generation: Small,
        len: Small,
        flags: u16,
    },
    User(UserAction),
}

#[derive(Debug, Copy, Clone, Arbitrary)]
struct Receive {
    size: Small,
    count: Small,
    responses: Small,
    in_order: bool,
}

/// What the user of the instance does.
#[derive(Debug, Arbitrary)]
enum UserAction {
    Open {
        key: Small,
        count: Small,
        in_order: bool,
        is_exempt: bool,
    },
    Send {
        channel: Small,
        len: Small,
    },
    Request {
        channel: Small,
    },
    Generation {
        channel: Small,
        number: Small,
    },
    Finish {
        channel: Small,
    },
    DropChannel {
        channel: Small,
    },
    Settle {
        message: Small,
        how: Small,
    },
    Abort,
    /// Lets the instance run until it has nothing to do.
    Run,
}

/// The state that the tasks of the user share.
#[derive(Default)]
struct User {
    channels: Mutex<Vec<ChannelSender>>,
    messages: Mutex<Vec<ReceivedMessage>>,
}

impl User {
    fn channel(&self, index: Small) -> Option<ChannelSender> {
        self.channels.lock().get(index.0 as usize).cloned()
    }

    async fn use_channel(&self, channel: Channel) {
        let (sender, mut receiver) = channel.split();
        self.channels.lock().push(sender);
        while let Ok(Some(message)) = receiver.recv().await {
            self.messages.lock().push(message);
        }
    }
}

struct Peer {
    raw: RawPeer,
    sequence: u64,
}

impl Peer {
    fn send_control(&mut self, frame_type: FrameType, payload: &[u8]) {
        self.sequence += 1;
        let len = payload.len() as u32;
        let header = FrameHeader {
            frame_type,
            payload_len: len.into(),
            content_len: len.into(),
            sequence: self.sequence.into(),
            ..FrameHeader::new_zeroed()
        };
        self.raw.send(0, &header, &ExtensionBytes::new(), payload);
    }

    fn send(&mut self, message: &ControlMessage<'_>) {
        let mut payload = [0; MAX_CONTROL_PAYLOAD];
        // `Action::Control` covers messages that cannot be encoded.
        if let Ok(len) = message.encode(&mut payload) {
            self.send_control(message.frame_type(), &payload[..len]);
        }
    }

    fn setup(&mut self, compression: bool) {
        self.send(&ControlMessage::Hello {
            min_version: 1,
            max_version: 1,
            role: migration_transport_protocol::Role::Destination,
            instance_id: "fuzz",
        });
        let compression = compression.then_some(Capability::CompressionLz4 {
            block_size: BlockSize::MIN,
        });
        let capabilities = [
            Capability::Generations,
            Capability::Connections { count: CONNECTIONS },
            Capability::ProtectionPolicy(ProtectionPolicy::None),
            Capability::ControlPath(ControlPath {
                send_backlog: None,
                receive_backlog: None,
                uninterrupted_unit: None,
                control_delay_limit: None,
                read_ahead: 0,
                control_buffers: 1,
                max_control_calls: 1,
                coalescing_limit: 0,
                connection_policy: ConnectionPolicy::Shared,
            }),
        ];
        let capabilities: Vec<_> = compression
            .into_iter()
            .chain(capabilities)
            .map(|capability| OfferedCapability {
                capability,
                required: true,
            })
            .collect();
        let mut payload = [0; MAX_CONTROL_PAYLOAD];
        let len = encode_capabilities(&capabilities, &mut payload).unwrap();
        self.send_control(FrameType::CAPABILITIES, &payload[..len]);
    }

    fn act(&mut self, action: &Action<'_>) {
        let agreement = |is_exempt| ChannelAgreement {
            guest_memory: GuestMemoryMode::None,
            protection: ChannelProtection::Default,
            class: TrafficClass::Bulk,
            abort_scope: scope(is_exempt),
        };
        let receive = |receive: &Receive| ReceiveParameters {
            buffer_size: u32::from(receive.size.0) * 16,
            buffer_count: receive.count.0.into(),
            response_buffers: receive.responses.0.into(),
            in_order: receive.in_order,
        };
        match action {
            Action::Frame {
                connection,
                header,
                extensions,
                payload,
            } => {
                let mut frame = FrameHeader::new_zeroed();
                frame.as_mut_bytes().copy_from_slice(header);
                // The stream stays in step, like the one of a real connection.
                frame.ext_words = (extensions.len() / 8).min(32) as u8;
                frame.payload_len = (payload.len() as u32).into();
                let mut bytes = ExtensionBytes::for_receive(frame.ext_words).unwrap();
                let len = bytes.as_bytes().len();
                bytes.as_mut_bytes().copy_from_slice(&extensions[..len]);
                self.raw.send((*connection).into(), &frame, &bytes, payload);
            }
            Action::Control {
                frame_type,
                payload,
            } => {
                let len = payload.len().min(MAX_CONTROL_PAYLOAD);
                self.send_control(FrameType(*frame_type), &payload[..len]);
            }
            Action::Open {
                id,
                key,
                receive: r,
                is_exempt,
            } => self.send(&ControlMessage::ChannelOpen {
                channel: id.get(),
                key: &format!("{}", key.0),
                receive: receive(r),
                agreement: agreement(*is_exempt),
            }),
            Action::Accept {
                id,
                receive: r,
                is_exempt,
            } => self.send(&ControlMessage::ChannelAccept {
                channel: id.get(),
                receive: receive(r),
                agreement: agreement(*is_exempt),
            }),
            Action::Reject { id, reason } => self.send(&ControlMessage::ChannelReject {
                channel: id.get(),
                reason: RejectReason::from_wire(reason.0).unwrap_or(RejectReason::Limit),
            }),
            Action::Close {
                id,
                is_reset,
                transmitted,
            } => self.send(&ControlMessage::ChannelClose {
                channel: id.get(),
                mode: if *is_reset {
                    CloseMode::Reset
                } else {
                    CloseMode::Graceful
                },
                frames_transmitted: transmitted.0.into(),
            }),
            Action::Error { id, sequence } => self.send(&ControlMessage::ChannelError {
                channel: id.get(),
                sequence: sequence.0.into(),
                code: 1,
            }),
            Action::Ack { id, through } => self.send(&ControlMessage::Ack(&[AckEntry {
                channel: id.get().into(),
                reserved: 0.into(),
                processed_through: u64::from(through.0).into(),
            }])),
            Action::Abort => self.send(&ControlMessage::Abort { code: 1, text: "" }),
            Action::AbortCut { last, entries } => {
                let entries: Vec<_> = entries
                    .iter()
                    .take(8)
                    .map(|(id, data, terminal)| AbortCutEntry {
                        channel: id.get().into(),
                        reserved: 0.into(),
                        data_frames: u64::from(data.0).into(),
                        terminal_frames: u64::from(terminal.0).into(),
                    })
                    .collect();
                self.send(&ControlMessage::AbortCut {
                    last: *last || entries.is_empty(),
                    entries: &entries,
                });
            }
            Action::Goodbye => self.send(&ControlMessage::Goodbye),
            Action::Message {
                connection,
                id,
                kind,
                sequence,
                generation,
                len,
                flags,
            } => {
                let frame_type = match kind.0 {
                    0..3 => FrameType::DATA,
                    3 | 4 => FrameType::REQUEST,
                    5 => FrameType::RESPONSE,
                    _ => FrameType::REQUEST_STATUS,
                };
                let is_terminal = kind.0 >= 5;
                let len = if kind.0 == 6 {
                    4
                } else {
                    u32::from(len.0) * 16
                };
                let number = u64::from(sequence.0);
                let header = FrameHeader {
                    frame_type,
                    flags: (*flags).into(),
                    channel_id: id.get().into(),
                    payload_len: len.into(),
                    content_len: len.into(),
                    generation: if is_terminal { 0 } else { generation.0.into() }.into(),
                    sequence: if is_terminal { 0 } else { number }.into(),
                    reply_to: if is_terminal { number } else { 0 }.into(),
                    ..FrameHeader::new_zeroed()
                };
                let payload = vec![1; len as usize];
                let connection = (*connection).into();
                self.raw
                    .send(connection, &header, &ExtensionBytes::new(), &payload);
            }
            Action::Compressed {
                connection,
                id,
                is_request,
                sequence,
                len,
                kind,
                encoded,
            } => {
                let len = u32::from(len.0) * 16;
                let head = CompressionHeader::new(len, BlockSize::MIN);
                let entry = BlockEntry {
                    kind: kind.0,
                    reserved: [0; 3],
                    encoded_len: (encoded.len() as u32).into(),
                };
                let payload = [head.as_bytes(), entry.as_bytes(), encoded].concat();
                let header = FrameHeader {
                    frame_type: if *is_request {
                        FrameType::REQUEST
                    } else {
                        FrameType::DATA
                    },
                    flags: FrameFlags::new().with_compressed(true).into_bits().into(),
                    channel_id: id.get().into(),
                    payload_len: (payload.len() as u32).into(),
                    content_len: len.into(),
                    sequence: u64::from(sequence.0).into(),
                    ..FrameHeader::new_zeroed()
                };
                let connection = (*connection).into();
                self.raw
                    .send(connection, &header, &ExtensionBytes::new(), &payload);
            }
            Action::User(_) => unreachable!(),
        }
    }
}

fn scope(is_exempt: bool) -> AbortScope {
    if is_exempt {
        AbortScope::Exempt
    } else {
        AbortScope::Affected
    }
}

/// Lets all tasks run until they wait.
async fn run() {
    for _ in 0..3 {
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
}

/// Performs an action of the user. Operations that can wait run in a task.
fn act(
    driver: &DefaultDriver,
    instance: &Arc<TransportInstance>,
    user: &Arc<User>,
    action: &UserAction,
) -> Option<Task<()>> {
    let user = user.clone();
    let task = match *action {
        UserAction::Open {
            key,
            count,
            in_order,
            is_exempt,
        } => {
            let instance = instance.clone();
            let mut config = ChannelConfig {
                receive: ReceiveConfig::window(count.0.into(), BUFFER_SIZE),
                abort_scope: scope(is_exempt),
                ..Default::default()
            };
            config.receive.response_buffers = Some(1);
            config.receive.in_order = in_order;
            driver.spawn("open", async move {
                let key = ChannelKey::new(&format!("{}", key.0)).unwrap();
                let result = instance.open_channel(&key, config).await;
                drop(instance);
                if let Ok(channel) = result {
                    user.use_channel(channel).await;
                }
            })
        }
        UserAction::Send { channel, len } => {
            let sender = user.channel(channel)?;
            driver.spawn("send", async move {
                let content = vec![2; usize::from(len.0) * 16];
                let message = Message::new().copy(&content);
                let options = SendOptions::default().with_compression(CompressionOverride::On);
                if let Ok(ticket) = sender.send(message, &options).await {
                    let _ = ticket.completed().await;
                }
            })
        }
        UserAction::Request { channel } => {
            let sender = user.channel(channel)?;
            driver.spawn("request", async move {
                let _ = sender
                    .request(Message::new(), &SendOptions::default())
                    .await;
            })
        }
        UserAction::Generation { channel, number } => {
            let sender = user.channel(channel)?;
            driver.spawn("generation", async move {
                let _ = sender.begin_generation(number.0.into()).await;
            })
        }
        UserAction::Finish { channel } => {
            let sender = user.channel(channel)?;
            driver.spawn("finish", async move {
                let _ = sender.finish().await;
            })
        }
        UserAction::DropChannel { channel } => {
            let mut channels = user.channels.lock();
            let index = channel.0 as usize;
            let dropped = (index < channels.len()).then(|| channels.remove(index));
            drop(channels);
            drop(dropped);
            return None;
        }
        UserAction::Settle { message, how } => {
            let mut messages = user.messages.lock();
            let index = message.0 as usize;
            let message = (index < messages.len()).then(|| messages.remove(index))?;
            drop(messages);
            // The transport has checked the length.
            assert!(message.data().len() <= BUFFER_SIZE as usize);
            match how.0 {
                0..3 => message.ack(),
                3 => message.ack_now(),
                4 => message.reject(1),
                5 if message.is_request() => {
                    let _ = message
                        .respond(Message::new(), &SendOptions::default())
                        .now_or_never();
                }
                _ => drop(message),
            }
            return None;
        }
        UserAction::Abort => {
            instance.abort(AbortReason {
                code: 1,
                text: String::new(),
            });
            return None;
        }
        UserAction::Run => return None,
    };
    Some(task)
}

async fn run_case(driver: DefaultDriver, input: Input<'_>) {
    let loopback = LoopbackConfig {
        connections: CONNECTIONS,
        ..Default::default()
    };
    let (backend, raw) = LoopbackBackend::with_raw_peer(&loopback);
    let mut peer = Peer { raw, sequence: 0 };
    let mut config = InstanceConfig::new(Role::Source, "fuzz");
    config.threading = Threading::OnDriver(Arc::new(driver.clone()));
    config.limits.control_buffers = 4;
    config.limits.max_control_calls = 4;
    config.limits.max_channels = 6;
    config.limits.max_pending_opens = 3;
    config.limits.max_message_size = 96;
    config.limits.memory_budget = 1024 * 1024;
    if input.compression {
        config.limits.codec_pool_bytes = 64 * 1024;
        config.compression = CompressionPolicy::Lz4 {
            block_size: BlockSize::MIN,
            required: true,
        };
    }

    let mut actions = input.actions.iter();
    if input.skip_setup {
        for action in actions.by_ref().take(4) {
            if !matches!(action, Action::User(_)) {
                peer.act(action);
            }
        }
        // The negotiation does not end otherwise.
        peer.raw.close();
    } else {
        peer.setup(input.compression);
    }
    let Ok(instance) = TransportInstance::establish(Box::new(backend), config).await else {
        return;
    };
    let instance = Arc::new(instance);
    let user = Arc::new(User::default());
    let mut tasks = Vec::new();
    for action in actions {
        match action {
            Action::User(UserAction::Run) => run().await,
            Action::User(action) => tasks.extend(act(&driver, &instance, &user, action)),
            action => peer.act(action),
        }
    }
    run().await;

    // Whatever happened, the end of the instance ends all operations.
    drop(peer);
    run().await;
    for task in &mut tasks {
        assert!(task.now_or_never().is_some(), "an operation did not end");
    }
    drop(instance);
    run().await;
}

fn do_fuzz(input: Input<'_>) {
    DefaultPool::run_with(async |driver| run_case(driver, input).await)
}

fuzz_target!(|input: Input<'_>| {
    xtask_fuzz::init_tracing_if_repro();
    do_fuzz(input)
});

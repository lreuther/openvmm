// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Sends and receives the messages without raw content.

use crate::protocol::CONTROL_CHANNEL;
use crate::protocol::ControlMessage;
use crate::protocol::SETUP_CHANNEL;
use crate::session::ControlChannels;
use crate::session::Session;
use crate::session::violation;
use futures::FutureExt;
use futures::StreamExt;
use migration_transport::ChannelReceiver;
use migration_transport::ChannelSender;
use migration_transport::Message;
use migration_transport::SendOptions;
use openvmm_defs::migration::MigrationError;

/// Receives messages in their order.
pub struct Inbox {
    control: ChannelReceiver,
    setup: ChannelReceiver,
}

/// Queues messages. They are sent in their order.
pub struct Outbox(mesh::Sender<Outgoing>);

enum Outgoing {
    Message(Box<ControlMessage>),
    Flush(mesh::OneshotSender<()>),
}

/// Sends the messages of an [`Outbox`].
pub struct Sending {
    control: ChannelSender,
    setup: ChannelSender,
    queue: mesh::Receiver<Outgoing>,
}

pub fn link(channels: ControlChannels) -> (Inbox, Outbox, Sending) {
    let ControlChannels { control, setup } = channels;
    let (send, queue) = mesh::channel();
    (
        Inbox {
            control: control.receiver,
            setup: setup.receiver,
        },
        Outbox(send),
        Sending {
            control: control.sender,
            setup: setup.sender,
            queue,
        },
    )
}

impl Inbox {
    /// Waits for the next message. The caller limits the time.
    pub async fn next(&mut self, session: &Session) -> Result<ControlMessage, MigrationError> {
        let (key, message) = futures::select_biased! {
            message = self.setup.recv().fuse() => (SETUP_CHANNEL, message),
            message = self.control.recv().fuse() => (CONTROL_CHANNEL, message),
        };
        let message = match message {
            Ok(Some(message)) => message,
            Ok(None) => return Err(violation(session, key, "the channel ended too early")),
            Err(error) => return Err(session.failed_step(key, error).await),
        };
        let content = ControlMessage::decode(message.data())
            .map_err(|error| session.invalid_data(key, &error))?;
        if content.channel() != key {
            let error = format!("{:?} belongs to another channel", content.message_type());
            return Err(violation(session, key, error));
        }
        message.ack();
        Ok(content)
    }
}

impl Outbox {
    pub fn send(&self, message: ControlMessage) {
        self.0.send(Outgoing::Message(Box::new(message)));
    }

    /// Completes when the other node has received all messages up to now. Never
    /// completes if this fails.
    pub fn flushed(&self) -> impl 'static + Send + Future<Output = ()> {
        let settled = self.settled();
        async {
            if !settled.await {
                std::future::pending::<()>().await;
            }
        }
    }

    /// Completes when the other node has received all messages up to now, or cannot
    /// receive them any more. Returns whether it has them.
    pub fn settled(&self) -> impl 'static + Send + Future<Output = bool> {
        let (send, flushed) = mesh::oneshot();
        self.0.send(Outgoing::Flush(send));
        async { flushed.await.is_ok() }
    }
}

impl Sending {
    /// Sends messages until the [`Outbox`] is dropped.
    pub async fn run(mut self, session: &Session) -> Result<(), MigrationError> {
        while let Some(outgoing) = self.queue.next().await {
            match outgoing {
                Outgoing::Message(message) => {
                    let channel = match message.channel() {
                        SETUP_CHANNEL => &self.setup,
                        _ => &self.control,
                    };
                    let name = format!("{:?}", message.message_type());
                    let data = message.encode();
                    let message = Message::new().copy(&data);
                    let _ticket = session
                        .step(&name, channel.send(message, &SendOptions::default()))
                        .await?;
                }
                Outgoing::Flush(done) => {
                    for (key, channel) in [
                        (CONTROL_CHANNEL, &self.control),
                        (SETUP_CHANNEL, &self.setup),
                    ] {
                        session.step(key, channel.flush()).await?;
                    }
                    done.send(());
                }
            }
        }
        Ok(())
    }
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The connection between the clients of both nodes.
//!
//! It uses the same port and the same setup as the connections for the
//! migration. Each message is one line with a JSON object.

use crate::decision::Outcome;
use anyhow::Context as _;
use futures::AsyncReadExt;
use futures::AsyncWriteExt;
use migration_transport_defs::tcp::ConnectionToken;
use migration_transport_defs::tcp::TcpConnectionSet;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_tcp::establish::MigrationListener;
use migration_transport_tcp::establish::connect_instance;
use pal_async::driver::Driver;
use pal_async::socket::PolledSocket;
use serde::Deserialize;
use serde::Serialize;
use std::net::SocketAddr;

/// The version of the messages. There is no compatibility between versions.
pub const VERSION: u32 = 3;

/// Distinguishes the link from the connections of a migration, which have a
/// random token.
const TOKEN: ConnectionToken = ConnectionToken(*b"migration_client");

/// The other client is not trusted, so the size of a message is limited.
const MAX_MESSAGE_SIZE: usize = 64 * 1024;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    /// Source: the first message.
    Offer {
        version: u32,
        migration_id: String,
        /// The token of the connections for the migration.
        token: [u8; 16],
        connections: u32,
        /// The disks of the VM. Each one is an encoded `DiskProperties` of the API.
        disks: Vec<Vec<u8>>,
    },
    /// Destination: the VM exists, and the source can connect.
    Ready,
    /// Destination: OpenVMM accepted the attempt.
    Started,
    /// Destination: the last message.
    Finished(Outcome),
    /// Either one: the attempt cannot start.
    Failed { error: String },
}

pub struct Link {
    stream: PolledSocket<socket2::Socket>,
    /// Received data that is not a complete message yet.
    received: Vec<u8>,
}

impl Link {
    /// Connects to the client of the destination.
    pub async fn connect(
        driver: &(impl ?Sized + Driver),
        address: SocketAddr,
        limits: &TcpStreamLimits,
    ) -> anyhow::Result<Self> {
        let connections = connect_instance(driver, address, TOKEN, 1, limits)
            .await
            .with_context(|| format!("failed to connect to the client at {address}"))?;
        Self::new(driver, connections)
    }

    /// Waits for the client of the source.
    pub async fn accept(
        driver: &(impl ?Sized + Driver),
        listener: &MigrationListener,
    ) -> anyhow::Result<Self> {
        Self::new(driver, listener.accept_instance(TOKEN, 1).await?)
    }

    fn new(
        driver: &(impl ?Sized + Driver),
        mut connections: TcpConnectionSet,
    ) -> anyhow::Result<Self> {
        let socket = connections.sockets.pop().context("no connection")?;
        Ok(Self {
            stream: PolledSocket::new(driver, socket)?,
            received: Vec::new(),
        })
    }

    pub async fn send(&mut self, message: &Message) -> anyhow::Result<()> {
        let mut line = serde_json::to_vec(message)?;
        line.push(b'\n');
        self.stream
            .write_all(&line)
            .await
            .context("the connection to the other client was lost")
    }

    /// Returns the next message. The caller can drop the future, and call the
    /// function again.
    pub async fn receive(&mut self) -> anyhow::Result<Message> {
        loop {
            if let Some(end) = self.received.iter().position(|&byte| byte == b'\n') {
                let message = serde_json::from_slice(&self.received[..end]);
                self.received.drain(..=end);
                return message.context("the other client sent an invalid message");
            }
            anyhow::ensure!(
                self.received.len() < MAX_MESSAGE_SIZE,
                "the other client sent a message that is too long"
            );
            let mut data = [0; 1024];
            let read = self.stream.read(&mut data).await;
            let len = read.context("the connection to the other client was lost")?;
            anyhow::ensure!(len != 0, "the other client closed the connection");
            self.received.extend_from_slice(&data[..len]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use std::io::Write;
    use std::sync::Arc;
    use test_with_tracing::test;

    #[async_test]
    async fn clients_exchange_messages(driver: DefaultDriver) {
        let limits = TcpStreamLimits::default();
        let any = "127.0.0.1:0".parse().unwrap();
        let listener = MigrationListener::bind(Arc::new(driver.clone()), any, &limits).unwrap();
        let (mut source, mut destination) = futures::future::try_join(
            Link::connect(&driver, listener.local_addr(), &limits),
            Link::accept(&driver, &listener),
        )
        .await
        .unwrap();
        for message in [
            Message::Offer {
                version: VERSION,
                migration_id: "a \"b\"\n".into(),
                token: [7; 16],
                connections: 2,
                disks: vec![vec![0, 255], Vec::new()],
            },
            Message::Ready,
            Message::Started,
            Message::Finished(Outcome::Moved),
            Message::Failed {
                error: "x".repeat(10_000),
            },
        ] {
            source.send(&message).await.unwrap();
            source.send(&Message::Ready).await.unwrap();
            assert_eq!(destination.receive().await.unwrap(), message);
            assert_eq!(destination.receive().await.unwrap(), Message::Ready);
        }
        drop(source);
        destination.receive().await.unwrap_err();
    }

    /// Runs `Link::receive` for data of an unknown program.
    async fn receive(driver: &DefaultDriver, data: &[u8]) -> anyhow::Result<Message> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let socket = listener.accept().unwrap().0.into();
        let mut link = Link {
            stream: PolledSocket::new(driver, socket).unwrap(),
            received: Vec::new(),
        };
        // The buffers of the system are larger than the data.
        peer.write_all(data).unwrap();
        drop(peer);
        link.receive().await
    }

    #[async_test]
    async fn invalid_messages_are_rejected(driver: DefaultDriver) {
        let started = br#"{"type":"started"}"#;
        receive(&driver, &[started, &b"\n"[..]].concat())
            .await
            .unwrap();
        for data in [
            &started[..],
            b"\n",
            b"\xff\n",
            br#"{"type":"unknown"}"#,
            b"{\"type\":\"offer\",\"version\":-1}\n",
            &vec![b' '; MAX_MESSAGE_SIZE + 1],
        ] {
            receive(&driver, data).await.unwrap_err();
        }
    }
}

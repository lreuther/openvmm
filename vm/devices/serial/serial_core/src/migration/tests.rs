// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use super::*;
use futures::AsyncReadExt;
use futures::AsyncWriteExt;
use futures::FutureExt;
use pal_async::async_test;
use std::sync::Weak;
use std::time::Instant;
use test_with_tracing::test;
use vmcore::migration::BorrowedResource;

/// The other side of the current connection. A connection that is not open has none.
#[derive(Default)]
struct Client {
    connection: Mutex<Weak<Mutex<Vec<u8>>>>,
    behavior: Mutex<Behavior>,
}

#[derive(Default, Copy, Clone)]
enum Behavior {
    #[default]
    Connects,
    Fails,
    Blocks,
}

struct Connection(Arc<Mutex<Vec<u8>>>);

impl From<Connection> for Resource<SerialBackendHandle> {
    fn from(_: Connection) -> Self {
        unreachable!()
    }
}

impl InspectMut for Connection {
    fn inspect_mut(&mut self, req: inspect::Request<'_>) {
        req.value("open");
    }
}

impl SerialIo for Connection {
    fn is_connected(&self) -> bool {
        true
    }

    fn poll_connect(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_disconnect(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Pending
    }
}

impl AsyncRead for Connection {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Pending
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.0.lock().extend(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl Client {
    fn received(&self) -> Option<Vec<u8>> {
        let connection = self.connection.lock().upgrade()?;
        let received = std::mem::take(&mut *connection.lock());
        Some(received)
    }
}

#[async_trait]
impl OpenSerial for Arc<Client> {
    async fn open(&self) -> anyhow::Result<Box<dyn SerialBackend>> {
        let behavior = *self.behavior.lock();
        match behavior {
            Behavior::Connects => {}
            Behavior::Fails => anyhow::bail!("nobody waits for the connection"),
            Behavior::Blocks => std::future::pending().await,
        }
        let received = Arc::default();
        *self.connection.lock() = Arc::downgrade(&received);
        Ok(Box::new(Connection(received)))
    }
}

/// Returns a port that has a backend, or that moves to this node later.
async fn port(open: bool) -> (Arc<Client>, MovableSerial, BorrowedResource) {
    let client = Arc::new(Client::default());
    let resources = ExternalResources::default();
    let backend = match open {
        true => Some(client.open().await.unwrap()),
        false => None,
    };
    let opener = Box::new(client.clone());
    let port = MovableSerial::new("serial/0".into(), backend, opener, &resources);
    let resource = resources.borrow_all().pop().unwrap();
    (client, port, resource)
}

async fn acquire(resource: &mut BorrowedResource) {
    let expected = ExpectedContent::AtLeast(Default::default());
    resource.acquire_ownership(&expected).await.unwrap();
}

/// The guest can have written something that nobody has received when it stops.
#[async_test]
async fn output_waits_for_the_next_connection() {
    let (client, mut port, mut resource) = port(true).await;
    port.write_all(b"before").await.unwrap();
    assert_eq!(client.received().unwrap(), b"before");

    resource.release_ownership().await;
    assert!(client.received().is_none(), "the connection is still open");
    // A device that sees a disconnected port drops its output.
    assert!(port.is_connected());
    let mut write = Box::pin(port.write_all(b"after"));
    assert!((&mut write).now_or_never().is_none());

    acquire(&mut resource).await;
    write.await.unwrap();
    assert_eq!(client.received().unwrap(), b"after");
}

/// The VM must not end because of its console.
#[async_test]
async fn a_missing_console_does_not_stop_the_vm() {
    for behavior in [Behavior::Fails, Behavior::Blocks] {
        let (client, mut port, mut resource) = port(false).await;
        assert!(client.received().is_none());
        *client.behavior.lock() = behavior;
        let start = Instant::now();
        acquire(&mut resource).await;
        assert!(start.elapsed() < OPEN_LIMIT * 2);
        assert!(!port.is_connected());
        assert_eq!(port.read(&mut [0]).await.unwrap(), 0);

        // The next attempt can be successful.
        *client.behavior.lock() = Behavior::Connects;
        resource.release_ownership().await;
        acquire(&mut resource).await;
        assert!(port.is_connected());
        port.write_all(b"output").await.unwrap();
        assert_eq!(client.received().unwrap(), b"output");
    }
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The backend of a serial port that a migration can close and open again while a device uses it.
//!
//! A live migration closes the socket of the console on the source, and opens the one of the
//! destination. The client of the console must connect again, or can wait for the connection of
//! the other node.
//!
//! While the backend is closed, each operation of the device waits. A device that is restored in
//! this time therefore keeps the output that the guest has already written.
//!
//! A VM can run without its console. If the backend cannot be opened again, the port behaves as
//! if nobody were connected, and the migration continues.

use crate::SerialIo;
use crate::disconnected::Disconnected;
use crate::resources::MovableSerialHandle;
use crate::resources::SerialBackend;
use anyhow::Context as _;
use async_trait::async_trait;
use futures::AsyncRead;
use futures::AsyncWrite;
use inspect::InspectMut;
use mesh::CancelContext;
use parking_lot::Mutex;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;
use vm_resource::IntoResource;
use vm_resource::Resource;
use vm_resource::kind::SerialBackendHandle;
use vmcore::migration::ExpectedContent;
use vmcore::migration::ExternalResource;
use vmcore::migration::ExternalResources;
use vmcore::migration::ResourceFingerprint;
use vmcore::migration::ResourceProperties;
use vmcore::migration::ResourceRegistration;

/// The VM does not run while it waits for its console.
const OPEN_LIMIT: Duration = Duration::from_secs(2);

/// Opens the backend of a serial port again.
#[async_trait]
pub trait OpenSerial: Send + Sync {
    /// Opens the backend.
    async fn open(&self) -> anyhow::Result<Box<dyn SerialBackend>>;
}

/// The backend of a serial port that a migration can move.
pub struct MovableSerial {
    shared: Arc<Shared>,
    _registration: ResourceRegistration,
}

struct Shared {
    name: String,
    opener: Box<dyn OpenSerial>,
    state: Mutex<State>,
}

struct State {
    /// `None` if the backend is closed.
    backend: Option<Box<dyn SerialBackend>>,
    /// The device waits for a backend.
    waker: Option<Waker>,
}

impl MovableSerial {
    /// Creates the port. The backend is `None` if the port moves to this node later. The
    /// migration finds the port in `resources`.
    pub fn new(
        name: String,
        backend: Option<Box<dyn SerialBackend>>,
        opener: Box<dyn OpenSerial>,
        resources: &ExternalResources,
    ) -> Self {
        let shared = Arc::new(Shared {
            name,
            opener,
            state: Mutex::new(State {
                backend,
                waker: None,
            }),
        });
        let resource = SerialResource(shared.clone());
        Self {
            shared,
            _registration: resources.register(Box::new(resource)),
        }
    }

    /// Runs an operation of the backend, or waits for one.
    fn poll<T>(
        &self,
        cx: &mut Context<'_>,
        operation: impl FnOnce(Pin<&mut dyn SerialBackend>, &mut Context<'_>) -> Poll<T>,
    ) -> Poll<T> {
        let mut state = self.shared.state.lock();
        match &mut state.backend {
            Some(backend) => operation(Pin::new(&mut **backend), cx),
            None => {
                state.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

impl From<MovableSerial> for Resource<SerialBackendHandle> {
    fn from(serial: MovableSerial) -> Self {
        let backend = serial.shared.state.lock().backend.take();
        MovableSerialHandle {
            name: serial.shared.name.clone(),
            backend: backend.map(|backend| backend.into_resource()),
        }
        .into_resource()
    }
}

impl InspectMut for MovableSerial {
    fn inspect_mut(&mut self, req: inspect::Request<'_>) {
        match &mut self.shared.state.lock().backend {
            Some(backend) => backend.inspect_mut(req),
            None => req.value("closed"),
        }
    }
}

impl SerialIo for MovableSerial {
    fn is_connected(&self) -> bool {
        let state = self.shared.state.lock();
        // A device drops its output if nobody is connected. This is not known yet.
        state.backend.as_ref().is_none_or(|b| b.is_connected())
    }

    fn poll_connect(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll(cx, |mut backend, cx| backend.poll_connect(cx))
    }

    fn poll_disconnect(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll(cx, |mut backend, cx| backend.poll_disconnect(cx))
    }
}

impl AsyncRead for MovableSerial {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.poll(cx, |backend, cx| backend.poll_read(cx, buf))
    }
}

impl AsyncWrite for MovableSerial {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll(cx, |backend, cx| backend.poll_write(cx, buf))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll(cx, |backend, cx| backend.poll_flush(cx))
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll(cx, |backend, cx| backend.poll_close(cx))
    }
}

/// The side of the port that belongs to a migration.
struct SerialResource(Arc<Shared>);

#[async_trait]
impl ExternalResource for SerialResource {
    fn resource_name(&self) -> &str {
        &self.0.name
    }

    async fn read_properties(&mut self) -> anyhow::Result<ResourceProperties> {
        // The guest only sees whether somebody is connected, which can change at any time.
        Ok(ResourceProperties::default())
    }

    async fn release_ownership(&mut self) -> ResourceFingerprint {
        let backend = self.0.state.lock().backend.take();
        drop(backend);
        ResourceFingerprint::default()
    }

    async fn acquire_ownership(&mut self, _expected: &ExpectedContent) -> anyhow::Result<()> {
        let mut limit = CancelContext::new().with_timeout(OPEN_LIMIT);
        let backend = limit.until_cancelled(self.0.opener.open()).await;
        let backend = backend.context("the console does not answer").flatten();
        let backend = backend.unwrap_or_else(|error| {
            tracing::warn!(
                port = self.0.name,
                error = error.as_ref() as &dyn std::error::Error,
                "the VM continues without a serial port"
            );
            Box::new(Disconnected)
        });
        let mut state = self.0.state.lock();
        state.backend = Some(backend);
        if let Some(waker) = state.waker.take() {
            waker.wake();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

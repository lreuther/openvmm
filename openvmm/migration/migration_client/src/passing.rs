// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Passes sockets to OpenVMM.
//!
//! This is the client of the resource-passing protocol, which
//! `openvmm_ttrpc_vmservice/src/resource_passing.md` describes. It uses the same
//! Unix socket as the RPC calls.

use anyhow::Context as _;
use futures::AsyncReadExt;
use futures::AsyncWriteExt;
use pal_async::driver::Driver;
use pal_async::socket::PolledSocket;
use std::path::Path;
use unix_socket::UnixStream;

#[cfg(unix)]
const MAGIC: [u8; 4] = [0xfd, b'F', b'D', 1];
#[cfg(windows)]
const MAGIC: [u8; 4] = [0xfd, b'H', b'P', 1];

const REGISTER: u8 = 1;

/// The names that a connection registered.
///
/// OpenVMM closes all resources that it did not use when this is dropped.
pub struct Registration {
    connection: PolledSocket<UnixStream>,
    #[cfg(windows)]
    process: pal::windows::socket::TargetProcess,
}

impl Registration {
    /// Connects to the management endpoint of OpenVMM.
    pub async fn connect(driver: &(impl ?Sized + Driver), path: &Path) -> anyhow::Result<Self> {
        let connection = PolledSocket::connect_unix(driver, path)
            .await
            .with_context(|| format!("failed to connect to {}", path.display()))?;
        Self::new(connection).await
    }

    async fn new(mut connection: PolledSocket<UnixStream>) -> anyhow::Result<Self> {
        let mut handshake = [0; 8];
        handshake[..4].copy_from_slice(&MAGIC);
        connection.write_all(&handshake).await?;
        connection
            .read_exact(&mut handshake)
            .await
            .context("OpenVMM does not support the transfer of resources")?;
        anyhow::ensure!(handshake[..4] == MAGIC, "unexpected handshake");
        Ok(Self {
            #[cfg(windows)]
            process: {
                let id = pal::windows::socket::unix_peer_process_id(connection.get())
                    .context("failed to find the OpenVMM process")?;
                pal::windows::socket::TargetProcess::open(id)
                    .with_context(|| format!("failed to open the OpenVMM process {id}"))?
            },
            connection,
        })
    }

    /// Passes a socket to OpenVMM. Requests can use it with this name.
    pub async fn register(&mut self, name: &str, socket: socket2::Socket) -> anyhow::Result<()> {
        let len = u8::try_from(name.len()).context("the name is too long")?;
        let mut request = vec![REGISTER, len];
        request.extend_from_slice(name.as_bytes());
        #[cfg(unix)]
        send_with_socket(&mut self.connection, &request, &socket).await?;
        // OpenVMM duplicates the handle before it replies. It must stay open
        // until then.
        #[cfg(windows)]
        let remote = self
            .process
            .duplicate(std::os::windows::io::AsSocket::as_socket(&socket))?;
        #[cfg(windows)]
        {
            request.extend_from_slice(&remote.value().to_le_bytes());
            self.connection.write_all(&request).await?;
        }

        let mut header = [0; 3];
        self.connection.read_exact(&mut header).await?;
        let [status, len @ ..] = header;
        let mut message = vec![0; u16::from_le_bytes(len).into()];
        self.connection.read_exact(&mut message).await?;
        anyhow::ensure!(
            status == 0,
            "OpenVMM rejected the resource: {}",
            String::from_utf8_lossy(&message)
        );
        Ok(())
    }
}

/// Sends a request together with the file descriptor of a socket.
#[cfg(unix)]
async fn send_with_socket(
    connection: &mut PolledSocket<UnixStream>,
    request: &[u8],
    socket: &socket2::Socket,
) -> anyhow::Result<()> {
    use pal_async::interest::InterestSlot;
    use pal_async::interest::PollEvents;
    use std::io::IoSlice;
    use std::os::fd::AsFd;

    let sent = std::future::poll_fn(|cx| {
        connection.poll_io(cx, InterestSlot::Write, PollEvents::OUT, |connection| {
            unix_socket::send_with_fds(
                connection.get().as_fd(),
                &[IoSlice::new(request)],
                [socket.as_fd()],
            )
        })
    })
    .await?;
    // The first part contained the file descriptor.
    connection.write_all(&request[sent..]).await?;
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use std::os::fd::AsFd;
    use test_with_tracing::test;

    /// Checks the bytes of the examples in `resource_passing.md`.
    #[async_test]
    async fn request_contains_the_socket(driver: DefaultDriver) {
        let (client, server) = UnixStream::pair().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            use std::io::Read;
            use std::io::Write;
            let mut server = server;
            let mut handshake = [0; 8];
            server.read_exact(&mut handshake).unwrap();
            assert_eq!(handshake, *b"\xfdFD\x01\0\0\0\0");
            server.write_all(&handshake).unwrap();
            let mut receiver = unix_socket::ScmReceiver::new(1);
            let mut request = [0; 16];
            let len = receiver.recv(server.as_fd(), &mut request).unwrap();
            assert_eq!(request[..len], *b"\x01\x02t0");
            let socket = receiver.drain().next().unwrap();
            let socket = std::net::TcpListener::from(socket);
            assert_eq!(socket.local_addr().unwrap(), address);
            server.write_all(&[0, 0, 0]).unwrap();
            // The second one is rejected.
            receiver.recv(server.as_fd(), &mut request).unwrap();
            server.write_all(b"\x01\x04\0boom").unwrap();
        });
        let connection = PolledSocket::new(&driver, client).unwrap();
        let mut registration = Registration::new(connection).await.unwrap();
        let socket = socket2::Socket::from(listener);
        let again = socket.try_clone().unwrap();
        registration.register("t0", socket).await.unwrap();
        let error = registration.register("t0", again).await.unwrap_err();
        assert!(error.to_string().contains("boom"), "{error:#}");
        server.join().unwrap();
    }
}

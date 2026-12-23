// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Forwards TCP connections, and can disturb them like a network.
//!
//! This works on all platforms, needs no privileges, and requires no change of
//! the nodes.

use parking_lot::Condvar;
use parking_lot::Mutex;
use std::io::Read;
use std::io::Write;
use std::net::Ipv4Addr;
use std::net::Shutdown;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::thread::JoinHandle;

const BUFFER_SIZE: usize = 256 * 1024;

/// A connection from the source to the destination.
struct Link {
    /// The connections to the two nodes.
    ends: [TcpStream; 2],
    is_stalled: Mutex<bool>,
    changed: Condvar,
}

impl Link {
    fn set_stalled(&self, is_stalled: bool) {
        *self.is_stalled.lock() = is_stalled;
        self.changed.notify_all();
    }

    fn close(&self) {
        for end in &self.ends {
            // Fails if the node has closed the connection.
            let _ = end.shutdown(Shutdown::Both);
        }
    }

    /// Forwards one direction. While the link is stalled, the other node does
    /// not even learn that the connection was closed.
    fn forward(&self, from: usize) {
        let (mut source, mut target) = (&self.ends[from], &self.ends[1 - from]);
        let mut buffer = vec![0; BUFFER_SIZE];
        loop {
            let len = source.read(&mut buffer).unwrap_or(0);
            let mut is_stalled = self.is_stalled.lock();
            while *is_stalled {
                self.changed.wait(&mut is_stalled);
            }
            drop(is_stalled);
            if len == 0 || target.write_all(&buffer[..len]).is_err() {
                break;
            }
        }
        let _ = target.shutdown(Shutdown::Write);
        // The other node can be blocked while it sends.
        let _ = source.shutdown(Shutdown::Read);
    }
}

#[derive(Default)]
struct Links {
    links: Vec<Arc<Link>>,
}

/// Connects two nodes.
pub struct Proxy {
    address: SocketAddr,
    links: Arc<Mutex<Links>>,
    acceptor: Option<JoinHandle<()>>,
}

impl Proxy {
    /// Forwards the next `count` connections to `destination`.
    pub fn new(destination: SocketAddr, count: u32) -> std::io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = listener.local_addr()?;
        let links = Arc::new(Mutex::new(Links::default()));
        let acceptor = std::thread::Builder::new()
            .name("proxy-accept".into())
            .spawn({
                let links = links.clone();
                move || {
                    for _ in 0..count {
                        let link = Self::accept(&listener, destination);
                        if let Err(error) = link.and_then(|link| links.lock().add(link)) {
                            tracing::error!(
                                error = &error as &dyn std::error::Error,
                                "failed to forward a connection"
                            );
                            return;
                        }
                    }
                }
            })?;
        Ok(Self {
            address,
            links,
            acceptor: Some(acceptor),
        })
    }

    fn accept(listener: &TcpListener, destination: SocketAddr) -> std::io::Result<Link> {
        let ends = [listener.accept()?.0, TcpStream::connect(destination)?];
        for end in &ends {
            end.set_nodelay(true)?;
        }
        Ok(Link {
            ends,
            is_stalled: Mutex::new(false),
            changed: Condvar::new(),
        })
    }

    /// Returns the address for the source.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Closes a connection.
    pub fn close(&self, connection: usize) {
        self.links.lock().links[connection].close();
    }

    /// Stops to forward the data of a connection in both directions.
    pub fn stall(&self, connection: usize) {
        self.links.lock().links[connection].set_stalled(true);
    }
}

impl Links {
    fn add(&mut self, link: Link) -> std::io::Result<()> {
        let link = Arc::new(link);
        self.links.push(link.clone());
        for from in 0..2 {
            let link = link.clone();
            // Never joined: on Windows, `shutdown` does not wake a blocked
            // `read`, so the thread can run until the node closes its end.
            std::thread::Builder::new()
                .name("proxy-forward".into())
                .spawn(move || link.forward(from))?;
        }
        Ok(())
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        // Ends the acceptor if the source did not open all connections.
        while let Some(acceptor) = self.acceptor.take_if(|acceptor| !acceptor.is_finished()) {
            let _ = TcpStream::connect(self.address);
            std::thread::yield_now();
            self.acceptor = Some(acceptor);
        }
        for link in std::mem::take(&mut self.links.lock().links) {
            link.close();
            link.set_stalled(false);
        }
        if let Some(acceptor) = self.acceptor.take() {
            acceptor.join().expect("the proxy does not panic");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use test_with_tracing::test;

    fn connect() -> (Proxy, TcpStream, TcpStream) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let proxy = Proxy::new(listener.local_addr().unwrap(), 1).unwrap();
        let mut a = TcpStream::connect(proxy.address()).unwrap();
        let mut b = listener.accept().unwrap().0;
        // The proxy knows the connection when it forwards data.
        a.write_all(b"x").unwrap();
        b.read_exact(&mut [0]).unwrap();
        for end in [&a, &b] {
            end.set_read_timeout(Some(Duration::from_millis(100)))
                .unwrap();
        }
        (proxy, a, b)
    }

    #[test]
    fn forwards_until_it_is_disturbed() {
        let mut buffer = [0; 8];
        let (proxy, mut a, mut b) = connect();
        a.write_all(b"request").unwrap();
        assert_eq!(b.read(&mut buffer).unwrap(), 7);
        b.write_all(b"answer").unwrap();
        assert_eq!(a.read(&mut buffer).unwrap(), 6);
        // A node that closes its direction still receives data.
        a.shutdown(Shutdown::Write).unwrap();
        assert_eq!(b.read(&mut buffer).unwrap(), 0);

        // Neither data nor the end of the connection arrives.
        proxy.stall(0);
        b.write_all(b"lost").unwrap();
        drop(b);
        assert!(a.read(&mut buffer).is_err());
        drop(proxy);

        let (proxy, mut a, mut b) = connect();
        proxy.close(0);
        for end in [&mut a, &mut b] {
            assert!(end.read(&mut buffer).is_ok_and(|len| len == 0));
        }
        drop(proxy);
        // The source never connects.
        drop(Proxy::new(a.local_addr().unwrap(), 2).unwrap());
    }
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Accepts connections for one or more migrations.

use super::EstablishError;
use super::connection_set;
use super::hello;
use super::hello::Hello;
use super::io_error;
use super::new_socket;
use super::read_hello;
use super::write_hello;
use futures::FutureExt;
use migration_transport_defs::Role;
use migration_transport_defs::tcp::ConnectionToken;
use migration_transport_defs::tcp::TcpConnectionSet;
use migration_transport_defs::tcp::TcpStreamLimits;
use pal_async::driver::SpawnDriver;
use pal_async::socket::PolledSocket;
use pal_async::task::Spawn;
use pal_async::task::Task;
use pal_async::timer::PolledTimer;
use parking_lot::Mutex;
use socket2::Socket;
use std::collections::HashMap;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::sync::Arc;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

/// How long a connection can take until it is assigned to an instance. Peers are
/// not authenticated yet, so they must not hold resources without a limit.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The maximum number of connections that are not assigned to an instance.
const MAX_HANDSHAKES: usize = 64;

/// Accepts the connections of one or more migrations to this node.
///
/// Accepts connections from its creation until it is dropped.
pub struct MigrationListener {
    local_addr: SocketAddr,
    limits: TcpStreamLimits,
    attempts: Arc<Attempts>,
    _task: Task<()>,
}

impl MigrationListener {
    /// Listens on `addr`.
    ///
    /// All connections get the same `limits`, because they must be set before a
    /// connection is accepted.
    pub fn bind(
        driver: Arc<dyn SpawnDriver>,
        addr: SocketAddr,
        limits: &TcpStreamLimits,
    ) -> Result<Self, EstablishError> {
        Self::bind_with_timeout(driver, addr, limits, HANDSHAKE_TIMEOUT)
    }

    fn bind_with_timeout(
        driver: Arc<dyn SpawnDriver>,
        addr: SocketAddr,
        limits: &TcpStreamLimits,
        handshake_timeout: Duration,
    ) -> Result<Self, EstablishError> {
        let socket = new_socket(addr, limits)?;
        // Without this, Unix systems block the address for some time after the
        // previous listener is gone. On Windows, the option would let another
        // process take over the address.
        if cfg!(unix) {
            socket
                .set_reuse_address(true)
                .map_err(io_error("configure the listening socket"))?;
        }
        socket
            .bind(&addr.into())
            .map_err(io_error("bind the listening socket"))?;
        socket
            .listen(MAX_HANDSHAKES as i32)
            .map_err(io_error("listen for connections"))?;
        let local_addr = socket
            .local_addr()
            .map_err(io_error("query the local address"))?
            .as_socket()
            .expect("the socket has an internet address");
        let socket =
            PolledSocket::new(&*driver, socket).map_err(io_error("register the socket"))?;
        let attempts = Arc::<Attempts>::default();
        let task = driver.spawn("migration-listener", {
            let (driver, attempts) = (driver.clone(), attempts.clone());
            async move { accept_connections(driver, socket, attempts, handshake_timeout).await }
        });
        Ok(Self {
            local_addr,
            limits: *limits,
            attempts,
            _task: task,
        })
    }

    /// Returns the address, e.g. to find the port that the system chose.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Waits for the `count` connections of the source that uses `token`.
    ///
    /// Several calls with different tokens can wait at the same time. A
    /// connection with an unknown token is kept for a short time, so the source
    /// can connect before this call. The function has no time limit. The caller
    /// can drop the future at any time, which closes the connections.
    pub async fn accept_instance(
        &self,
        token: ConnectionToken,
        count: u32,
    ) -> Result<TcpConnectionSet, EstablishError> {
        if count == 0 {
            return Err(EstablishError::NoConnections);
        }
        let mut attempt = self.attempts.start(token, count)?;
        let mut sockets: Vec<Option<Socket>> = (0..count).map(|_| None).collect();
        for _ in 0..count {
            let (index, socket) = attempt.arrivals.recv().await.expect("attempt is active")?;
            sockets[index as usize] = Some(socket);
        }
        drop(attempt);
        let sockets = sockets
            .into_iter()
            .map(|socket| socket.expect("each index arrives once"))
            .collect();
        connection_set(Role::Destination, token, sockets, &self.limits)
    }
}

type Arrival = Result<(u32, Socket), EstablishError>;

/// The calls that wait for connections.
#[derive(Default)]
struct Attempts(Mutex<State>);

#[derive(Default)]
struct State {
    attempts: HashMap<ConnectionToken, Attempt>,
    last_id: u64,
    /// The handshakes that wait for a call with their token.
    waiting: HashMap<u64, Waker>,
}

impl State {
    fn next_id(&mut self) -> u64 {
        self.last_id += 1;
        self.last_id
    }
}

/// A handshake that waits for a call.
struct Waiting<'a> {
    attempts: &'a Attempts,
    id: u64,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let _waker = self.attempts.0.lock().waiting.remove(&self.id);
    }
}

struct Attempt {
    id: u64,
    /// The connections that arrived.
    taken: Vec<bool>,
    arrivals: mesh::Sender<Arrival>,
}

/// The registration of a call.
struct ActiveAttempt<'a> {
    attempts: &'a Attempts,
    token: ConnectionToken,
    arrivals: mesh::Receiver<Arrival>,
}

impl Drop for ActiveAttempt<'_> {
    fn drop(&mut self) {
        let _attempt = self.attempts.0.lock().attempts.remove(&self.token);
    }
}

/// Why a connection cannot be assigned.
#[derive(Debug, PartialEq, Eq)]
enum ClaimError {
    /// The destination expects this number of connections.
    Count(u32),
    /// A connection with the same index exists.
    Duplicate,
}

/// The index of a connection that is reserved for it.
struct Claim {
    attempt: u64,
    arrivals: mesh::Sender<Arrival>,
}

impl Attempts {
    fn start(
        &self,
        token: ConnectionToken,
        count: u32,
    ) -> Result<ActiveAttempt<'_>, EstablishError> {
        let (send, recv) = mesh::channel();
        let waiting = {
            let mut state = self.0.lock();
            if state.attempts.contains_key(&token) {
                return Err(EstablishError::TokenInUse);
            }
            let attempt = Attempt {
                id: state.next_id(),
                taken: vec![false; count as usize],
                arrivals: send,
            };
            state.attempts.insert(token, attempt);
            std::mem::take(&mut state.waiting)
        };
        waiting.into_values().for_each(Waker::wake);
        Ok(ActiveAttempt {
            attempts: self,
            token,
            arrivals: recv,
        })
    }

    /// Waits for a call with the token of a connection, and reserves the index
    /// of the connection.
    async fn claim(&self, hello: &Hello) -> Result<Claim, ClaimError> {
        let waiting = Waiting {
            attempts: self,
            id: self.0.lock().next_id(),
        };
        poll_fn(|cx| {
            let mut state = self.0.lock();
            let Some(attempt) = state.attempts.get_mut(&hello.token) else {
                state.waiting.insert(waiting.id, cx.waker().clone());
                return Poll::Pending;
            };
            let count = attempt.taken.len() as u32;
            if hello.count != count {
                return Poll::Ready(Err(ClaimError::Count(count)));
            }
            let taken = &mut attempt.taken[hello.index as usize];
            Poll::Ready(if std::mem::replace(taken, true) {
                Err(ClaimError::Duplicate)
            } else {
                Ok(Claim {
                    attempt: attempt.id,
                    arrivals: attempt.arrivals.clone(),
                })
            })
        })
        .await
    }

    /// Lets another connection use an index.
    fn release(&self, hello: &Hello, claim: &Claim) {
        if let Some(attempt) = self.0.lock().attempts.get_mut(&hello.token)
            && attempt.id == claim.attempt
        {
            attempt.taken[hello.index as usize] = false;
        }
    }

    /// Ends a call with an error.
    fn fail(&self, token: &ConnectionToken, error: EstablishError) {
        if let Some(attempt) = self.0.lock().attempts.get(token) {
            attempt.arrivals.send(Err(error));
        }
    }
}

async fn accept_connections(
    driver: Arc<dyn SpawnDriver>,
    mut listener: PolledSocket<Socket>,
    attempts: Arc<Attempts>,
    handshake_timeout: Duration,
) {
    let mut handshakes: Vec<Task<()>> = Vec::new();
    loop {
        let socket = match listener.accept().await {
            Ok((socket, _)) => socket,
            Err(error) => {
                tracelimit::warn_ratelimited!(
                    error = &error as &dyn std::error::Error,
                    "failed to accept a migration connection"
                );
                // The process can be out of handles. Do not retry at once.
                PolledTimer::new(&*driver)
                    .sleep(Duration::from_millis(100))
                    .await;
                continue;
            }
        };
        handshakes.retain_mut(|task| task.now_or_never().is_none());
        if handshakes.len() >= MAX_HANDSHAKES {
            tracelimit::warn_ratelimited!("too many unassigned migration connections");
            continue;
        }
        handshakes.push(driver.spawn("migration-handshake", {
            let (driver, attempts) = (driver.clone(), attempts.clone());
            async move {
                let mut timer = PolledTimer::new(&*driver);
                let result = futures::select_biased! {
                    result = handshake(&*driver, socket, &attempts).fuse() => result,
                    _ = timer.sleep(handshake_timeout).fuse() => {
                        tracelimit::warn_ratelimited!(
                            "migration connection is not assigned in time"
                        );
                        return;
                    }
                };
                if let Err(error) = result {
                    tracelimit::warn_ratelimited!(
                        error = &error as &dyn std::error::Error,
                        "migration connection failed"
                    );
                }
            }
        }));
    }
}

/// Assigns a connection to an instance.
async fn handshake(
    driver: &dyn SpawnDriver,
    socket: Socket,
    attempts: &Attempts,
) -> Result<(), EstablishError> {
    let mut socket = PolledSocket::new(driver, socket).map_err(io_error("register the socket"))?;
    let hello = match Hello::parse_request(&read_hello(&mut socket).await?) {
        Ok(hello) => hello,
        Err(error) => {
            if let EstablishError::Version(_) = error {
                write_hello(&mut socket, &hello::version_reply()).await?;
            }
            return Err(error);
        }
    };
    let claim = match attempts.claim(&hello).await {
        Ok(claim) => claim,
        Err(ClaimError::Count(count)) => {
            attempts.fail(
                &hello.token,
                EstablishError::CountMismatch {
                    local: count,
                    peer: hello.count,
                },
            );
            return write_hello(&mut socket, &hello.reject(count)).await;
        }
        Err(ClaimError::Duplicate) => return Err(EstablishError::InvalidHello),
    };
    if let Err(error) = write_hello(&mut socket, &hello.accept()).await {
        attempts.release(&hello, &claim);
        return Err(error);
    }
    claim.arrivals.send(Ok((hello.index, socket.into_inner())));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::connect_instance;
    use super::super::hello::HELLO_SIZE;
    use super::*;
    use futures::AsyncReadExt;
    use futures::AsyncWriteExt;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use std::io::Read;
    use std::io::Write;
    use std::net::Ipv4Addr;
    use std::net::TcpStream;
    use test_with_tracing::test;

    const TOKEN: ConnectionToken = ConnectionToken([1; 16]);
    const OTHER_TOKEN: ConnectionToken = ConnectionToken([2; 16]);

    fn listen(driver: &DefaultDriver, timeout: Duration) -> MigrationListener {
        MigrationListener::bind_with_timeout(
            Arc::new(driver.clone()),
            (Ipv4Addr::LOCALHOST, 0).into(),
            &TcpStreamLimits::default(),
            timeout,
        )
        .unwrap()
    }

    async fn connect(
        driver: &DefaultDriver,
        listener: &MigrationListener,
        token: ConnectionToken,
        count: u32,
    ) -> Result<TcpConnectionSet, EstablishError> {
        let limits = TcpStreamLimits::default();
        connect_instance(driver, listener.local_addr(), token, count, &limits).await
    }

    /// Sends bytes like an unknown program, and returns the answer.
    async fn exchange(
        driver: &DefaultDriver,
        listener: &MigrationListener,
        request: &[u8],
    ) -> Vec<u8> {
        let mut socket = PolledSocket::connect_tcp(driver, listener.local_addr())
            .await
            .unwrap();
        socket.write_all(request).await.unwrap();
        let mut answer = Vec::new();
        let _ = socket.read_to_end(&mut answer).await;
        answer
    }

    /// Checks that the sockets with the same index are connected.
    fn check_sockets(source: TcpConnectionSet, destination: TcpConnectionSet, count: usize) {
        assert_eq!(source.token, destination.token);
        assert_eq!(source.role, Role::Source);
        assert_eq!(destination.role, Role::Destination);
        assert_eq!(
            (source.sockets.len(), destination.sockets.len()),
            (count, count)
        );
        for (index, (a, b)) in source
            .sockets
            .into_iter()
            .zip(destination.sockets)
            .enumerate()
        {
            let (mut a, mut b) = (TcpStream::from(a), TcpStream::from(b));
            a.write_all(&[index as u8]).unwrap();
            let mut received = [0xff];
            b.read_exact(&mut received).unwrap();
            assert_eq!(received, [index as u8]);
        }
    }

    #[async_test]
    async fn one_listener_serves_several_instances(driver: DefaultDriver) {
        let listener = listen(&driver, HANDSHAKE_TIMEOUT);
        let (source, other_source, other, destination) = futures::try_join!(
            connect(&driver, &listener, TOKEN, 5),
            connect(&driver, &listener, OTHER_TOKEN, 2),
            listener.accept_instance(OTHER_TOKEN, 2),
            listener.accept_instance(TOKEN, 5),
        )
        .unwrap();
        check_sockets(source, destination, 5);
        check_sockets(other_source, other, 2);
        // The token is free again.
        let (source, destination) = futures::try_join!(
            connect(&driver, &listener, TOKEN, 1),
            listener.accept_instance(TOKEN, 1),
        )
        .unwrap();
        check_sockets(source, destination, 1);
    }

    #[async_test]
    async fn source_can_connect_first(driver: DefaultDriver) {
        let listener = listen(&driver, HANDSHAKE_TIMEOUT);
        let accept = async {
            let mut timer = PolledTimer::new(&driver);
            // Wait until the listener knows the connections.
            while listener.attempts.0.lock().waiting.len() != 3 {
                timer.sleep(Duration::from_millis(1)).await;
            }
            listener.accept_instance(TOKEN, 3).await
        };
        let (source, destination) =
            futures::try_join!(connect(&driver, &listener, TOKEN, 3), accept).unwrap();
        check_sockets(source, destination, 3);
        assert!(listener.attempts.0.lock().waiting.is_empty());
    }

    #[async_test]
    async fn unknown_token_is_not_accepted(driver: DefaultDriver) {
        let listener = listen(&driver, Duration::from_millis(50));
        let mut accept = std::pin::pin!(listener.accept_instance(TOKEN, 1).fuse());
        let result = futures::select_biased! {
            _ = accept => panic!("connection has another token"),
            result = connect(&driver, &listener, OTHER_TOKEN, 1).fuse() => result,
        };
        assert!(matches!(result, Err(EstablishError::Closed)), "{result:?}");
        // Nothing remains of the connection.
        assert!(listener.attempts.0.lock().waiting.is_empty());

        // The other call still works.
        let (source, destination) =
            futures::try_join!(connect(&driver, &listener, TOKEN, 1), accept).unwrap();
        check_sockets(source, destination, 1);
    }

    #[async_test]
    async fn both_nodes_notice_a_different_count(driver: DefaultDriver) {
        let listener = listen(&driver, HANDSHAKE_TIMEOUT);
        let (source, destination) = futures::join!(
            connect(&driver, &listener, TOKEN, 2),
            listener.accept_instance(TOKEN, 3),
        );
        assert!(matches!(
            source,
            Err(EstablishError::CountMismatch { local: 2, peer: 3 })
        ));
        assert!(matches!(
            destination,
            Err(EstablishError::CountMismatch { local: 3, peer: 2 })
        ));
    }

    /// Invalid connections do not affect a valid one, and get an answer only if
    /// they come from another version.
    #[async_test]
    async fn invalid_connections_are_closed(driver: DefaultDriver) {
        let listener = listen(&driver, Duration::from_millis(500));
        let hello = Hello {
            token: TOKEN,
            index: 0,
            count: 2,
        };
        let mut accept = std::pin::pin!(listener.accept_instance(TOKEN, 2).fuse());
        let test = async {
            let request = b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n";
            assert_eq!(exchange(&driver, &listener, request).await, b"");
            assert_eq!(exchange(&driver, &listener, &[0xff; 100]).await, b"");

            let mut version = hello.request();
            version[8] = 9;
            let answer: [u8; HELLO_SIZE] = exchange(&driver, &listener, &version)
                .await
                .try_into()
                .unwrap();
            assert_eq!(answer, hello::version_reply());

            let join = async |hello: Hello| {
                let mut socket = PolledSocket::connect_tcp(&driver, listener.local_addr())
                    .await
                    .unwrap();
                socket.write_all(&hello.request()).await.unwrap();
                let mut answer = [0; HELLO_SIZE];
                socket.read_exact(&mut answer).await.unwrap();
                hello.check_reply(&answer).unwrap();
            };
            join(hello).await;
            // A second connection with the same index.
            assert_eq!(exchange(&driver, &listener, &hello.request()).await, b"");

            // A connection that sends nothing does not block others.
            let _idle = TcpStream::connect(listener.local_addr()).unwrap();
            join(Hello { index: 1, ..hello }).await;
        };
        let ((), destination) = futures::join!(test, &mut accept);
        assert_eq!(destination.unwrap().sockets.len(), 2);
    }

    #[async_test]
    async fn calls_can_be_cancelled(driver: DefaultDriver) {
        let listener = listen(&driver, HANDSHAKE_TIMEOUT);
        let mut first = Box::pin(listener.accept_instance(TOKEN, 1));
        assert!((&mut first).now_or_never().is_none());
        assert!(matches!(
            listener.accept_instance(TOKEN, 1).await,
            Err(EstablishError::TokenInUse)
        ));
        drop(first);
        let (source, destination) = futures::try_join!(
            connect(&driver, &listener, TOKEN, 1),
            listener.accept_instance(TOKEN, 1),
        )
        .unwrap();
        check_sockets(source, destination, 1);
        for result in [
            listener.accept_instance(TOKEN, 0).await,
            connect(&driver, &listener, TOKEN, 0).await,
        ] {
            assert!(matches!(result, Err(EstablishError::NoConnections)));
        }
    }

    /// The limits apply to both ends, and the terms report what is in effect.
    #[async_test]
    async fn limits_apply_to_all_sockets(driver: DefaultDriver) {
        let limits = TcpStreamLimits {
            receive_buffer: Some(128 * 1024),
            send_buffer: Some(256 * 1024),
            notsent_lowat: None,
            gso_bytes: None,
        };
        let listener = MigrationListener::bind(
            Arc::new(driver.clone()),
            (Ipv4Addr::LOCALHOST, 0).into(),
            &limits,
        )
        .unwrap();
        let (source, destination) = futures::try_join!(
            connect_instance(&driver, listener.local_addr(), TOKEN, 2, &limits),
            listener.accept_instance(TOKEN, 2),
        )
        .unwrap();
        for connections in [source, destination] {
            for socket in &connections.sockets {
                assert_eq!(socket.recv_buffer_size().unwrap(), 128 * 1024);
                assert_eq!(socket.send_buffer_size().unwrap(), 256 * 1024);
            }
            assert_eq!(connections.terms.receive_backlog, Some(128 * 1024));
            let extra = if cfg!(target_os = "linux") { 512 } else { 0 };
            assert_eq!(connections.terms.send_backlog, Some((256 + extra) * 1024));
        }

        let listener = MigrationListener::bind(
            Arc::new(driver.clone()),
            (Ipv4Addr::LOCALHOST, 0).into(),
            &TcpStreamLimits::UNLIMITED,
        )
        .unwrap();
        let (_, destination) = futures::try_join!(
            connect_instance(&driver, listener.local_addr(), TOKEN, 1, &limits),
            listener.accept_instance(TOKEN, 1),
        )
        .unwrap();
        // Linux has a maximum for the automatic tuning.
        let terms = destination.terms;
        assert_eq!(terms.receive_backlog.is_some(), cfg!(target_os = "linux"));
        assert_eq!(terms.send_backlog.is_some(), cfg!(target_os = "linux"));
    }

    #[cfg(target_os = "linux")]
    #[async_test]
    async fn unsent_data_is_limited(driver: DefaultDriver) {
        let listener = listen(&driver, HANDSHAKE_TIMEOUT);
        let (source, destination) = futures::try_join!(
            connect(&driver, &listener, TOKEN, 1),
            listener.accept_instance(TOKEN, 1),
        )
        .unwrap();
        for connections in [source, destination] {
            let socket = &connections.sockets[0];
            assert_eq!(socket.tcp_notsent_lowat().unwrap(), 128 * 1024);
            assert_eq!(connections.terms.send_backlog, Some((128 + 512) * 1024));
        }
    }

    /// The size from the environment counts only if the device conforms to it.
    #[cfg(target_os = "linux")]
    #[async_test]
    async fn segmentation_offload_size_is_verified(driver: DefaultDriver) {
        let listener = listen(&driver, HANDSHAKE_TIMEOUT);
        for (gso_bytes, expected) in [(500_000, 500_000), (1000, 512 * 1024)] {
            let limits = TcpStreamLimits {
                gso_bytes: Some(gso_bytes),
                ..Default::default()
            };
            let (source, _destination) = futures::try_join!(
                connect_instance(&driver, listener.local_addr(), TOKEN, 1, &limits),
                listener.accept_instance(TOKEN, 1),
            )
            .unwrap();
            assert_eq!(source.terms.send_backlog, Some(128 * 1024 + expected));
        }
    }
}

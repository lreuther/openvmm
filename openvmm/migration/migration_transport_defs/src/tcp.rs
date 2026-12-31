// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Types of the TCP backend.

use crate::BackendHandle;
use crate::Role;
use mesh::MeshPayload;

/// The provider ID of the TCP backend.
pub const PROVIDER_ID: &str = "tcp";

/// Identifies the connections of one migration attempt.
///
/// The orchestration chooses a random token for each attempt. The token
/// protects against accidental mix-ups when several migrations use one
/// listener. It does not authenticate the peer.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, MeshPayload)]
pub struct ConnectionToken(pub [u8; 16]);

/// Limits for the data that the kernel buffers per connection.
///
/// The limits bound how long bulk data can delay control frames. `None` leaves
/// the decision to the operating system.
#[derive(Debug, Copy, Clone, PartialEq, Eq, MeshPayload)]
pub struct TcpStreamLimits {
    /// The size of the receive buffer, in bytes.
    ///
    /// It must exceed the bandwidth-delay product of the network. A limit
    /// disables the automatic tuning of the receive window. Linux also counts
    /// the unused parts of the network buffers. It can drop packets that fit
    /// into the window that it announced before, if the buffer cannot grow.
    pub receive_buffer: Option<u32>,
    /// The size of the send buffer, in bytes.
    pub send_buffer: Option<u32>,
    /// The number of unsent bytes above which the kernel accepts no more data
    /// (`TCP_NOTSENT_LOWAT`). Only used on Linux.
    pub notsent_lowat: Option<u32>,
    /// The largest segmentation offload size that the environment configured
    /// for the network device, in bytes. Only used on Linux.
    ///
    /// The value is used only if it can be verified. Otherwise, the maximum of
    /// the kernel counts.
    pub gso_bytes: Option<u32>,
}

impl TcpStreamLimits {
    /// Limits that leave all decisions to the operating system. The control
    /// delay bound can then be unknown.
    pub const UNLIMITED: Self = Self {
        receive_buffer: None,
        send_buffer: None,
        notsent_lowat: None,
        gso_bytes: None,
    };
}

// The defaults bound the unsent data on each platform: Linux with
// `TCP_NOTSENT_LOWAT`, Windows with the size of the send buffer.
//
// Linux adapts the receive buffer, because a fixed size causes dropped packets
// and retransmission timeouts. The data in the receive buffer does not delay
// control frames that have their own connection.
impl Default for TcpStreamLimits {
    fn default() -> Self {
        const BUFFER: u32 = 4 * 1024 * 1024;
        Self {
            receive_buffer: cfg!(not(target_os = "linux")).then_some(BUFFER),
            send_buffer: cfg!(windows).then_some(BUFFER),
            notsent_lowat: cfg!(target_os = "linux").then_some(128 * 1024),
            gso_bytes: None,
        }
    }
}

/// The most data that the kernel can hold per connection, as measured when the
/// connections were established.
///
/// `None` means that there is no maximum, or that it is unknown.
#[derive(Debug, Copy, Clone, PartialEq, Eq, MeshPayload)]
pub struct TcpStreamTerms {
    /// The maximum number of unsent bytes in the sending kernel.
    pub send_backlog: Option<u64>,
    /// The maximum number of bytes in flight to this node and unread in its
    /// kernel.
    pub receive_backlog: Option<u64>,
}

/// The established connections of one transport instance.
#[derive(Debug, MeshPayload)]
pub struct TcpConnectionSet {
    /// The role of the node that owns this end of the connections.
    pub role: Role,
    /// The token of the migration attempt.
    pub token: ConnectionToken,
    /// The connected sockets, in order of the connection index. Connection 0
    /// carries the control frames.
    pub sockets: Vec<socket2::Socket>,
    /// The buffering of the kernel.
    pub terms: TcpStreamTerms,
}

impl From<TcpConnectionSet> for BackendHandle {
    fn from(connections: TcpConnectionSet) -> Self {
        Self::new(PROVIDER_ID, connections)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh::OwnedMessage;
    use std::io::Read;
    use std::io::Write;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use test_with_tracing::test;

    /// Serializes `value` like a transfer to another process.
    fn transfer<T: MeshPayload + Send + 'static>(value: T) -> T {
        OwnedMessage::serialized(OwnedMessage::new(value).serialize())
            .parse()
            .unwrap()
    }

    #[test]
    fn handle_transfers_usable_sockets_in_order() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (mut peers, sockets) = (0..2)
            .map(|_| {
                let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
                (peer, listener.accept().unwrap().0.into())
            })
            .unzip::<_, _, Vec<_>, Vec<socket2::Socket>>();
        let terms = TcpStreamTerms {
            send_backlog: Some(655_360),
            receive_backlog: None,
        };

        let handle = transfer(BackendHandle::from(TcpConnectionSet {
            role: Role::Destination,
            token: ConnectionToken([7; 16]),
            sockets,
            terms,
        }));
        assert_eq!(handle.provider, PROVIDER_ID);
        let connections: TcpConnectionSet = handle.payload.parse().unwrap();
        assert_eq!(connections.role, Role::Destination);
        assert_eq!(connections.token, ConnectionToken([7; 16]));
        assert_eq!(connections.terms, terms);

        assert_eq!(connections.sockets.len(), peers.len());
        for (index, (peer, mut socket)) in peers.iter_mut().zip(connections.sockets).enumerate() {
            peer.write_all(&[index as u8]).unwrap();
            let mut received = [0xff];
            socket.read_exact(&mut received).unwrap();
            assert_eq!(received, [index as u8]);
        }
    }

    #[test]
    fn limits_round_trip() {
        for limits in [TcpStreamLimits::default(), TcpStreamLimits::UNLIMITED] {
            assert_eq!(transfer(limits), limits);
        }
    }
}

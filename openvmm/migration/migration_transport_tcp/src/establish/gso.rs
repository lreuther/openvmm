// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Finds the largest segmentation offload buffer of a connection on Linux.
//!
//! The kernel adds data to a connection in buffers of at most this size. It
//! depends on the network device, which only the netlink interface reports.

#![cfg(target_os = "linux")]

use socket2::Domain;
use socket2::Protocol;
use socket2::Socket;
use socket2::Type;
use std::io;
use std::io::Read;
use std::net::IpAddr;
use std::net::SocketAddr;
use zerocopy::FromBytes;
use zerocopy::FromZeros;
use zerocopy::Immutable;
use zerocopy::IntoBytes;
use zerocopy::KnownLayout;

const REQUEST: u16 = libc::NLM_F_REQUEST as u16;

/// The limit for IPv4, which `libc` does not define for all targets.
const IFLA_GSO_IPV4_MAX_SIZE: u16 = 63;

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct MessageHeader {
    len: u32,
    message_type: u16,
    flags: u16,
    sequence: u32,
    port: u32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct RouteMessage {
    family: u8,
    destination_bits: u8,
    source_bits: u8,
    tos: u8,
    table: u8,
    protocol: u8,
    scope: u8,
    route_type: u8,
    flags: u32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct LinkMessage {
    family: u8,
    reserved: u8,
    device_type: u16,
    index: u32,
    flags: u32,
    change: u32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct AttributeHeader {
    len: u16,
    attribute_type: u16,
}

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

fn attribute(attribute_type: u16, value: &[u8]) -> Vec<u8> {
    let header = AttributeHeader {
        len: (size_of::<AttributeHeader>() + value.len()) as u16,
        attribute_type,
    };
    // All values here are multiples of 4 bytes, so there is no padding.
    [header.as_bytes(), value].concat()
}

/// Returns the value of an attribute with 32 bits.
fn find_attribute(mut attributes: &[u8], attribute_type: u16) -> Option<u32> {
    while let Ok((header, _)) = AttributeHeader::read_from_prefix(attributes) {
        let len = header.len as usize;
        let value = attributes.get(size_of::<AttributeHeader>()..len)?;
        if header.attribute_type == attribute_type {
            return u32::read_from_bytes(value).ok();
        }
        attributes = attributes.get(len.next_multiple_of(4)..)?;
    }
    None
}

/// Sends a request, and returns the attributes of the answer.
fn query<T: IntoBytes + Immutable>(
    socket: &mut Socket,
    message_type: u16,
    message: &T,
    attributes: &[u8],
) -> io::Result<Vec<u8>> {
    let len = size_of::<MessageHeader>() + size_of::<T>();
    let header = MessageHeader {
        len: (len + attributes.len()) as u32,
        message_type,
        flags: REQUEST,
        sequence: 0,
        port: 0,
    };
    socket.send(&[header.as_bytes(), message.as_bytes(), attributes].concat())?;
    let mut answer = vec![0; 64 * 1024];
    let n = socket.read(&mut answer)?;
    let (header, _) = MessageHeader::read_from_prefix(&answer).map_err(|_| invalid())?;
    // Requests have the numbers of the answers (`RTM_NEW*`) plus 2.
    if header.message_type != message_type - 2 || header.len as usize > n {
        return Err(invalid());
    }
    let attributes = answer.get(len..header.len as usize);
    attributes.map(<[u8]>::to_vec).ok_or_else(invalid)
}

/// Returns the maximum size of a segmentation offload buffer for a connected
/// socket, with its current route.
pub fn maximum(connection: &Socket) -> io::Result<u64> {
    let address = |address: socket2::SockAddr| -> io::Result<IpAddr> {
        let address: SocketAddr = address.as_socket().ok_or_else(invalid)?;
        Ok(address.ip().to_canonical())
    };
    let (local, peer) = (
        address(connection.local_addr()?)?,
        address(connection.peer_addr()?)?,
    );
    let bytes = |address: IpAddr| match address {
        IpAddr::V4(address) => address.octets().to_vec(),
        IpAddr::V6(address) => address.octets().to_vec(),
    };
    let (source, destination) = (bytes(local), bytes(peer));

    let mut socket = Socket::new(
        Domain::from(libc::AF_NETLINK),
        Type::DGRAM,
        Some(Protocol::from(libc::NETLINK_ROUTE)),
    )?;
    let route = RouteMessage {
        family: match peer {
            IpAddr::V4(_) => libc::AF_INET as u8,
            IpAddr::V6(_) => libc::AF_INET6 as u8,
        },
        destination_bits: destination.len() as u8 * 8,
        source_bits: source.len() as u8 * 8,
        ..RouteMessage::new_zeroed()
    };
    let addresses = [
        attribute(libc::RTA_DST, &destination),
        attribute(libc::RTA_SRC, &source),
    ]
    .concat();
    let route = query(&mut socket, libc::RTM_GETROUTE, &route, &addresses)?;
    let index = find_attribute(&route, libc::RTA_OIF).ok_or_else(invalid)?;

    let link = LinkMessage {
        index,
        ..LinkMessage::new_zeroed()
    };
    let link = query(&mut socket, libc::RTM_GETLINK, &link, &[])?;
    // Older kernels use one limit for both protocols.
    [libc::IFLA_GSO_MAX_SIZE, IFLA_GSO_IPV4_MAX_SIZE]
        .into_iter()
        .filter_map(|limit| find_attribute(&link, limit))
        .max()
        .map(Into::into)
        .ok_or_else(invalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use test_with_tracing::test;

    #[test]
    fn finds_the_size_of_the_local_device() {
        for address in ["127.0.0.1:0", "[::1]:0"] {
            // IPv6 can be disabled.
            let Ok(listener) = TcpListener::bind(address) else {
                continue;
            };
            let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let size = maximum(&client.into()).unwrap();
            assert!((1500..=512 * 1024).contains(&size), "{size}");
        }
    }

    #[test]
    fn invalid_attributes_are_ignored() {
        let attributes = [attribute(1, &[0; 8]), attribute(2, &7u32.to_ne_bytes())].concat();
        assert_eq!(find_attribute(&attributes, 2), Some(7));
        assert_eq!(find_attribute(&attributes, 1), None);
        assert_eq!(find_attribute(&attributes, 3), None);
        assert_eq!(find_attribute(&attributes[..18], 2), None);
        // A length of zero must not cause an endless loop.
        assert_eq!(find_attribute(&[0; 16], 1), None);
    }
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The first bytes on each connection.
//!
//! The source sends a [`ConnectHello`], and the destination answers with one.
//! They assign the connection to a migration attempt and give it its index.

use super::EstablishError;
use bitfield_struct::bitfield;
use migration_transport_defs::tcp::ConnectionToken;
use zerocopy::FromBytes;
use zerocopy::Immutable;
use zerocopy::IntoBytes;
use zerocopy::KnownLayout;
use zerocopy::little_endian::U32;

pub const HELLO_SIZE: usize = 64;

const MAGIC: [u8; 8] = *b"OVMLMTX\0";
const VERSION: u32 = 1;

#[bitfield(u32)]
#[derive(PartialEq, Eq)]
struct HelloFlags {
    /// The destination sent the message.
    reply: bool,
    /// The destination does not accept the connection. Only valid in a reply,
    /// which then contains the values that the destination expects.
    rejected: bool,
    #[bits(30)]
    _reserved: u32,
}

#[repr(C)]
#[derive(Debug, Copy, Clone, FromBytes, IntoBytes, Immutable, KnownLayout)]
struct ConnectHello {
    magic: [u8; 8],
    version: U32,
    flags: U32,
    token: [u8; 16],
    /// The index of the connection.
    index: U32,
    /// The number of connections of the attempt.
    count: U32,
    reserved: [u8; 24],
}

const _: () = assert!(size_of::<ConnectHello>() == HELLO_SIZE);

/// The connection that a hello describes.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Hello {
    pub token: ConnectionToken,
    pub index: u32,
    pub count: u32,
}

impl Hello {
    fn encode(&self, flags: HelloFlags) -> [u8; HELLO_SIZE] {
        zerocopy::transmute!(ConnectHello {
            magic: MAGIC,
            version: VERSION.into(),
            flags: flags.into_bits().into(),
            token: self.token.0,
            index: self.index.into(),
            count: self.count.into(),
            reserved: [0; 24],
        })
    }

    /// Returns the message of the source.
    pub fn request(&self) -> [u8; HELLO_SIZE] {
        self.encode(HelloFlags::new())
    }

    /// Returns the answer that accepts the connection.
    pub fn accept(&self) -> [u8; HELLO_SIZE] {
        self.encode(HelloFlags::new().with_reply(true))
    }

    /// Returns the answer that rejects the connection, because the destination
    /// expects `count` connections.
    pub fn reject(&self, count: u32) -> [u8; HELLO_SIZE] {
        Self { count, ..*self }.encode(HelloFlags::new().with_reply(true).with_rejected(true))
    }

    /// Decodes the message of the source.
    pub fn parse_request(bytes: &[u8; HELLO_SIZE]) -> Result<Self, EstablishError> {
        let (hello, flags) = decode(bytes)?;
        if flags != HelloFlags::new() || hello.index >= hello.count {
            return Err(EstablishError::InvalidHello);
        }
        Ok(hello)
    }

    /// Checks the answer to this message.
    pub fn check_reply(&self, bytes: &[u8; HELLO_SIZE]) -> Result<(), EstablishError> {
        let (reply, flags) = decode(bytes)?;
        if (reply.token, reply.index) != (self.token, self.index) {
            return Err(EstablishError::InvalidHello);
        }
        if flags == HelloFlags::new().with_reply(true) && reply.count == self.count {
            Ok(())
        } else if flags == HelloFlags::new().with_reply(true).with_rejected(true) {
            Err(EstablishError::CountMismatch {
                local: self.count,
                peer: reply.count,
            })
        } else {
            Err(EstablishError::InvalidHello)
        }
    }
}

fn decode(bytes: &[u8; HELLO_SIZE]) -> Result<(Hello, HelloFlags), EstablishError> {
    let hello: ConnectHello = zerocopy::transmute!(*bytes);
    if hello.magic != MAGIC {
        return Err(EstablishError::InvalidHello);
    }
    // The other fields can have another meaning in another version.
    if hello.version.get() != VERSION {
        return Err(EstablishError::Version(hello.version.get()));
    }
    if hello.reserved != [0; 24] {
        return Err(EstablishError::InvalidHello);
    }
    Ok((
        Hello {
            token: ConnectionToken(hello.token),
            index: hello.index.get(),
            count: hello.count.get(),
        },
        HelloFlags::from_bits(hello.flags.get()),
    ))
}

/// Returns the answer to a source with another version.
pub fn version_reply() -> [u8; HELLO_SIZE] {
    Hello {
        token: ConnectionToken([0; 16]),
        index: 0,
        count: 0,
    }
    .reject(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    const HELLO: Hello = Hello {
        token: ConnectionToken([7; 16]),
        index: 2,
        count: 3,
    };

    #[test]
    fn layout_is_stable() {
        let bytes = HELLO.request();
        assert_eq!(&bytes[..8], b"OVMLMTX\0");
        assert_eq!(bytes[8..16], [1, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(bytes[16..32], [7; 16]);
        assert_eq!(bytes[32..40], [2, 0, 0, 0, 3, 0, 0, 0]);
        assert_eq!(bytes[40..], [0; 24]);
        assert_eq!(HELLO.accept()[12], 1);
        assert_eq!(HELLO.reject(5)[12], 3);
    }

    #[test]
    fn valid_messages() {
        assert_eq!(Hello::parse_request(&HELLO.request()).unwrap(), HELLO);
        HELLO.check_reply(&HELLO.accept()).unwrap();
        assert!(matches!(
            HELLO.check_reply(&HELLO.reject(5)),
            Err(EstablishError::CountMismatch { local: 3, peer: 5 })
        ));
    }

    /// Every changed byte is noticed, except in the token and the index of a
    /// request.
    #[test]
    fn changed_bytes_are_errors() {
        for offset in 0..HELLO_SIZE {
            let mut request = HELLO.request();
            request[offset] ^= 0x80;
            match Hello::parse_request(&request) {
                Ok(hello) => assert!(hello != HELLO && matches!(offset, 16..32 | 36..40)),
                Err(EstablishError::Version(_)) => assert!(matches!(offset, 8..12)),
                Err(error) => assert!(matches!(error, EstablishError::InvalidHello)),
            }
            let mut reply = HELLO.accept();
            reply[offset] ^= 0x80;
            assert!(HELLO.check_reply(&reply).is_err(), "offset {offset}");
        }
        // For example an echo service.
        assert!(HELLO.check_reply(&HELLO.request()).is_err());
        assert!(Hello::parse_request(&HELLO.accept()).is_err());
    }

    #[test]
    fn index_must_be_below_the_count() {
        for (index, count) in [(0, 0), (3, 3), (u32::MAX, 1)] {
            let hello = Hello {
                index,
                count,
                ..HELLO
            };
            assert!(matches!(
                Hello::parse_request(&hello.request()),
                Err(EstablishError::InvalidHello)
            ));
        }
    }
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Header extensions.
//!
//! Extensions follow the frame header. Each one has a 2-byte type, a 2-byte
//! data length and the data, padded to 8 bytes. A receiver skips extensions
//! that it does not know, unless they are critical.

use open_enum::open_enum;
use thiserror::Error;

/// The maximum length of all extensions of a frame, in 8-byte words.
pub const MAX_EXTENSION_WORDS: u8 = 32;

/// The maximum length of all extensions of a frame, in bytes.
pub const MAX_EXTENSION_BYTES: usize = MAX_EXTENSION_WORDS as usize * WORD;

/// The maximum length of the data of an extension, in bytes.
pub const MAX_EXTENSION_DATA: usize = MAX_EXTENSION_BYTES - ENTRY_HEADER;

const WORD: usize = 8;
const ENTRY_HEADER: usize = 4;

open_enum! {
    /// The type of an extension. Zero is not a valid type.
    pub enum ExtensionType: u16 {
        /// An opaque trace context. Only in `HELLO` frames.
        TRACE_CONTEXT = 0x0001,
    }
}

impl ExtensionType {
    const CRITICAL: u16 = 1 << 15;

    /// Returns whether a receiver that does not know the type must reject the
    /// frame.
    pub fn is_critical(self) -> bool {
        self.0 & Self::CRITICAL != 0
    }

    fn is_known(self) -> bool {
        matches!(self, Self::TRACE_CONTEXT)
    }
}

/// A rule that the extensions of a frame violate.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ExtensionError {
    /// The extensions do not fit into the space for them.
    #[error("extensions are too long")]
    TooLong,
    /// An entry is truncated, has the type zero, or has non-zero padding.
    #[error("malformed extension")]
    Malformed,
    /// A critical extension is unknown.
    #[error("unknown critical extension {0:?}")]
    UnknownCritical(ExtensionType),
}

/// An extension.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Extension<'a> {
    /// The type.
    pub extension_type: ExtensionType,
    /// The data, without padding.
    pub data: &'a [u8],
}

/// Validated extensions of a frame.
#[derive(Debug, Copy, Clone)]
pub struct Extensions<'a>(&'a [u8]);

impl<'a> Extensions<'a> {
    /// Validates the bytes between a frame header and its payload.
    pub fn parse(bytes: &'a [u8]) -> Result<Self, ExtensionError> {
        if bytes.len() > MAX_EXTENSION_BYTES {
            return Err(ExtensionError::TooLong);
        }
        let mut rest = bytes;
        while !rest.is_empty() {
            let (extension, next) = split_first(rest).ok_or(ExtensionError::Malformed)?;
            let extension_type = extension.extension_type;
            if extension_type.is_critical() && !extension_type.is_known() {
                return Err(ExtensionError::UnknownCritical(extension_type));
            }
            rest = next;
        }
        Ok(Self(bytes))
    }

    /// Returns all extensions, including unknown ones.
    pub fn iter(&self) -> impl Iterator<Item = Extension<'a>> + use<'a> {
        let mut rest = self.0;
        std::iter::from_fn(move || {
            let (extension, next) = split_first(rest)?;
            rest = next;
            Some(extension)
        })
    }
}

/// Splits off the first extension. Returns `None` if it is malformed or if
/// `bytes` is empty.
fn split_first(bytes: &[u8]) -> Option<(Extension<'_>, &[u8])> {
    let &[t0, t1, l0, l1, ..] = bytes else {
        return None;
    };
    let extension_type = ExtensionType(u16::from_le_bytes([t0, t1]));
    let end = ENTRY_HEADER + usize::from(u16::from_le_bytes([l0, l1]));
    let (entry, rest) = bytes.split_at_checked(end.next_multiple_of(WORD))?;
    let (used, padding) = entry.split_at(end);
    if extension_type.0 == 0 || padding.iter().any(|&b| b != 0) {
        return None;
    }
    let extension = Extension {
        extension_type,
        data: &used[ENTRY_HEADER..],
    };
    Some((extension, rest))
}

/// Fixed storage for the extensions of one frame.
#[derive(Clone)]
pub struct ExtensionBytes {
    data: [u8; MAX_EXTENSION_BYTES],
    words: u8,
}

impl ExtensionBytes {
    /// Returns storage without extensions.
    pub const fn new() -> Self {
        Self {
            data: [0; MAX_EXTENSION_BYTES],
            words: 0,
        }
    }

    /// Returns zeroed storage of `words` words, into which a receiver reads
    /// the extensions of a frame.
    pub fn for_receive(words: u8) -> Result<Self, ExtensionError> {
        if words > MAX_EXTENSION_WORDS {
            return Err(ExtensionError::TooLong);
        }
        Ok(Self {
            words,
            ..Self::new()
        })
    }

    /// Appends an extension.
    pub fn push(&mut self, extension: Extension<'_>) -> Result<(), ExtensionError> {
        let Extension {
            extension_type,
            data,
        } = extension;
        if extension_type.0 == 0 {
            return Err(ExtensionError::Malformed);
        }
        let start = self.as_bytes().len();
        let len = (ENTRY_HEADER + data.len()).next_multiple_of(WORD);
        let entry = self
            .data
            .get_mut(start..)
            .and_then(|free| free.get_mut(..len))
            .ok_or(ExtensionError::TooLong)?;
        // The length fits, because the storage is smaller than 64 KiB.
        entry[..2].copy_from_slice(&extension_type.0.to_le_bytes());
        entry[2..4].copy_from_slice(&(data.len() as u16).to_le_bytes());
        entry[ENTRY_HEADER..][..data.len()].copy_from_slice(data);
        self.words += (len / WORD) as u8;
        Ok(())
    }

    /// Returns the length in 8-byte words, as stored in the frame header.
    pub fn words(&self) -> u8 {
        self.words
    }

    /// Returns the encoded extensions.
    pub fn as_bytes(&self) -> &[u8] {
        &self.data[..usize::from(self.words) * WORD]
    }

    /// Returns the encoded extensions for writing.
    pub fn as_mut_bytes(&mut self) -> &mut [u8] {
        &mut self.data[..usize::from(self.words) * WORD]
    }
}

impl std::fmt::Debug for ExtensionBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ExtensionBytes")
            .field(&self.as_bytes())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn round_trips() {
        let extensions = [
            Extension {
                extension_type: ExtensionType::TRACE_CONTEXT,
                data: b"context",
            },
            Extension {
                extension_type: ExtensionType(0x7fff),
                data: b"",
            },
            Extension {
                extension_type: ExtensionType(2),
                data: b"1234",
            },
        ];
        let mut bytes = ExtensionBytes::new();
        for extension in extensions {
            bytes.push(extension).unwrap();
        }
        assert_eq!(
            bytes.as_bytes(),
            b"\x01\0\x07\0context\0\0\0\0\0\xff\x7f\0\0\0\0\0\0\x02\0\x04\x001234"
        );
        assert_eq!(bytes.words(), 4);

        let mut received = ExtensionBytes::for_receive(bytes.words()).unwrap();
        received.as_mut_bytes().copy_from_slice(bytes.as_bytes());
        let parsed = Extensions::parse(received.as_bytes()).unwrap();
        assert_eq!(parsed.iter().collect::<Vec<_>>(), extensions);
    }

    #[test]
    fn storage_is_bounded() {
        let mut bytes = ExtensionBytes::new();
        let extension = |data| Extension {
            extension_type: ExtensionType(2),
            data,
        };
        assert_eq!(
            bytes.push(extension(&[0; MAX_EXTENSION_BYTES - 3])),
            Err(ExtensionError::TooLong)
        );
        bytes
            .push(extension(&[0xff; MAX_EXTENSION_BYTES - 4]))
            .unwrap();
        assert_eq!(bytes.words(), MAX_EXTENSION_WORDS);
        assert!(Extensions::parse(bytes.as_bytes()).is_ok());
        assert_eq!(bytes.push(extension(&[])), Err(ExtensionError::TooLong));
        assert!(ExtensionBytes::for_receive(MAX_EXTENSION_WORDS + 1).is_err());
        let too_long = [bytes.as_bytes(), &[2, 0, 0, 0, 0, 0, 0, 0]].concat();
        assert_eq!(
            Extensions::parse(&too_long).unwrap_err(),
            ExtensionError::TooLong
        );
    }

    #[test]
    fn rejects_malformed_extensions() {
        let cases: [(&[u8], ExtensionError); 6] = [
            // Truncated entry header.
            (&[1, 0, 0], ExtensionError::Malformed),
            // Data beyond the end.
            (&[1, 0, 5, 0, 0, 0, 0, 0], ExtensionError::Malformed),
            // Missing padding.
            (&[1, 0, 1, 0, 0], ExtensionError::Malformed),
            // Non-zero padding.
            (&[1, 0, 1, 0, 0, 0, 0, 1], ExtensionError::Malformed),
            // Type zero.
            (&[0; 8], ExtensionError::Malformed),
            (
                &[2, 0x80, 0, 0, 0, 0, 0, 0],
                ExtensionError::UnknownCritical(ExtensionType(0x8002)),
            ),
        ];
        for (bytes, error) in cases {
            assert_eq!(Extensions::parse(bytes).unwrap_err(), error, "{bytes:?}");
        }
    }
}

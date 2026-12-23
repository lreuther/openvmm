// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Bounds-checked reading and writing of control payloads.

use crate::control::ControlError;
use zerocopy::FromBytes;
use zerocopy::Immutable;
use zerocopy::IntoBytes;
use zerocopy::KnownLayout;
use zerocopy::Unaligned;

/// The alignment of variable-length fields.
const FIELD_ALIGNMENT: usize = 8;

pub(crate) fn require_zero(bytes: &[u8]) -> Result<(), ControlError> {
    if bytes.iter().all(|&b| b == 0) {
        Ok(())
    } else {
        Err(ControlError::ReservedNotZero)
    }
}

/// Reads fields from the front of a payload.
pub(crate) struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn read<T: FromBytes>(&mut self) -> Result<T, ControlError> {
        let (value, rest) = T::read_from_prefix(self.0).map_err(|_| ControlError::Truncated)?;
        self.0 = rest;
        Ok(value)
    }

    pub fn bytes(&mut self, len: usize) -> Result<&'a [u8], ControlError> {
        let (bytes, rest) = self
            .0
            .split_at_checked(len)
            .ok_or(ControlError::Truncated)?;
        self.0 = rest;
        Ok(bytes)
    }

    /// Reads `len` bytes and the padding that follows them.
    pub fn padded_bytes(&mut self, len: usize) -> Result<&'a [u8], ControlError> {
        let bytes = self.bytes(len)?;
        require_zero(self.bytes(len.next_multiple_of(FIELD_ALIGNMENT) - len)?)?;
        Ok(bytes)
    }

    /// Reads the rest of the payload as an array.
    pub fn entries<T>(self) -> Result<&'a [T], ControlError>
    where
        T: FromBytes + Immutable + KnownLayout + Unaligned,
    {
        <[T]>::ref_from_bytes(self.0).map_err(|_| ControlError::Truncated)
    }

    pub fn rest(self) -> &'a [u8] {
        self.0
    }

    pub fn finish(self) -> Result<(), ControlError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(ControlError::TrailingBytes)
        }
    }
}

/// Appends fields to a payload.
pub(crate) struct Writer<'a> {
    buffer: &'a mut [u8],
    len: usize,
}

impl<'a> Writer<'a> {
    pub fn new(buffer: &'a mut [u8]) -> Self {
        Self { buffer, len: 0 }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn write(
        &mut self,
        value: &(impl IntoBytes + Immutable + ?Sized),
    ) -> Result<(), ControlError> {
        let bytes = value.as_bytes();
        self.buffer
            .get_mut(self.len..)
            .and_then(|b| b.get_mut(..bytes.len()))
            .ok_or(ControlError::TooLong)?
            .copy_from_slice(bytes);
        self.len += bytes.len();
        Ok(())
    }

    /// Writes `bytes` and the padding that follows them.
    pub fn write_padded(&mut self, bytes: &[u8]) -> Result<(), ControlError> {
        self.write(bytes)?;
        let padding = bytes.len().next_multiple_of(FIELD_ALIGNMENT) - bytes.len();
        self.write(&[0u8; FIELD_ALIGNMENT][..padding])
    }
}

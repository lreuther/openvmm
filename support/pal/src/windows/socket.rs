// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Conversions of handles that are sockets.

use std::io;
use std::os::windows::io::AsHandle;
use std::os::windows::io::AsRawHandle;
use std::os::windows::io::BorrowedSocket;
use std::os::windows::io::FromRawSocket;
use std::os::windows::io::IntoRawHandle;
use std::os::windows::io::OwnedHandle;
use std::os::windows::io::OwnedSocket;
use windows_sys::Win32::Networking::WinSock;

/// Returns `handle` as a socket. Fails if it is not one.
pub fn as_socket(handle: &impl AsHandle) -> io::Result<BorrowedSocket<'_>> {
    let raw = handle.as_handle().as_raw_handle() as WinSock::SOCKET;
    let mut kind = 0i32;
    let mut len = size_of_val(&kind) as i32;
    // SAFETY: the handle is open, and the buffer has the size that the option
    // needs. The call fails for a handle that is not a socket.
    let result = unsafe {
        WinSock::getsockopt(
            raw,
            WinSock::SOL_SOCKET,
            WinSock::SO_TYPE,
            (&raw mut kind).cast(),
            &mut len,
        )
    };
    if result != 0 {
        // SAFETY: the function has no requirements.
        return Err(io::Error::from_raw_os_error(unsafe {
            WinSock::WSAGetLastError()
        }));
    }
    // SAFETY: the handle is a socket, and stays open for the lifetime.
    Ok(unsafe { BorrowedSocket::borrow_raw(raw as _) })
}

/// Converts `handle` to a socket. Fails if it is not one.
pub fn into_socket(handle: OwnedHandle) -> io::Result<OwnedSocket> {
    as_socket(&handle)?;
    // SAFETY: the handle is a socket, and this function owns it.
    Ok(unsafe { OwnedSocket::from_raw_socket(handle.into_raw_handle() as _) })
}

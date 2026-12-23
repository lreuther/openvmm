// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Conversions of handles that are sockets, and passing of sockets between
//! processes.

use std::io;
use std::os::windows::io::AsHandle;
use std::os::windows::io::AsRawHandle;
use std::os::windows::io::AsRawSocket;
use std::os::windows::io::AsSocket;
use std::os::windows::io::BorrowedSocket;
use std::os::windows::io::FromRawHandle;
use std::os::windows::io::FromRawSocket;
use std::os::windows::io::IntoRawHandle;
use std::os::windows::io::OwnedHandle;
use std::os::windows::io::OwnedSocket;
use std::os::windows::io::RawHandle;
use std::ptr::null;
use std::ptr::null_mut;
use windows_sys::Win32::Foundation::DUPLICATE_CLOSE_SOURCE;
use windows_sys::Win32::Foundation::DUPLICATE_SAME_ACCESS;
use windows_sys::Win32::Foundation::DuplicateHandle;
use windows_sys::Win32::Networking::WinSock;
use windows_sys::Win32::System::Threading::GetCurrentProcess;
use windows_sys::Win32::System::Threading::OpenProcess;
use windows_sys::Win32::System::Threading::PROCESS_DUP_HANDLE;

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
        return Err(last_socket_error());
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

/// Returns the ID of the process at the other end of a connected Unix socket.
pub fn unix_peer_process_id(socket: &impl AsSocket) -> io::Result<u32> {
    let mut process_id = 0u32;
    let mut len = 0;
    // SAFETY: the socket is open, and the output buffer has the size that the
    // request needs. The call is not overlapped.
    let result = unsafe {
        WinSock::WSAIoctl(
            socket.as_socket().as_raw_socket() as _,
            WinSock::SIO_AF_UNIX_GETPEERPID,
            null(),
            0,
            (&raw mut process_id).cast(),
            size_of_val(&process_id) as u32,
            &mut len,
            null_mut(),
            None,
        )
    };
    if result != 0 {
        return Err(last_socket_error());
    }
    Ok(process_id)
}

/// Another process to which this one passes sockets.
pub struct TargetProcess(OwnedHandle);

impl TargetProcess {
    /// Opens a process. Needs the right to duplicate handles into it.
    pub fn open(process_id: u32) -> io::Result<Self> {
        // SAFETY: the function has no requirements.
        let process = unsafe { OpenProcess(PROCESS_DUP_HANDLE, 0, process_id) };
        if process.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the handle is valid, and nothing else owns it.
        Ok(Self(unsafe { OwnedHandle::from_raw_handle(process) }))
    }

    /// Duplicates a socket into the process.
    ///
    /// Windows does not document this for all kinds of sockets. It works for
    /// the ones of the system providers, e.g. TCP.
    pub fn duplicate(&self, socket: BorrowedSocket<'_>) -> io::Result<RemoteSocket<'_>> {
        let mut value = null_mut();
        // SAFETY: both processes and the source handle are valid. The new handle
        // belongs to the other process.
        let result = unsafe {
            DuplicateHandle(
                GetCurrentProcess(),
                socket.as_raw_socket() as _,
                self.0.as_raw_handle(),
                &mut value,
                0,
                0,
                DUPLICATE_SAME_ACCESS,
            )
        };
        if result == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(RemoteSocket {
            process: self,
            value: value.addr(),
        })
    }
}

/// A socket in another process. Dropping it closes the handle there.
pub struct RemoteSocket<'a> {
    process: &'a TargetProcess,
    value: usize,
}

impl RemoteSocket<'_> {
    /// The value of the handle in the other process.
    pub fn value(&self) -> u64 {
        self.value as u64
    }
}

impl Drop for RemoteSocket<'_> {
    fn drop(&mut self) {
        // SAFETY: this object owns the handle in the other process. Without a
        // target process, the call only closes it.
        unsafe {
            DuplicateHandle(
                self.process.0.as_raw_handle(),
                self.value as RawHandle,
                null_mut(),
                null_mut(),
                0,
                0,
                DUPLICATE_CLOSE_SOURCE,
            );
        }
    }
}

fn last_socket_error() -> io::Error {
    // SAFETY: the function has no requirements.
    io::Error::from_raw_os_error(unsafe { WinSock::WSAGetLastError() })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::io::Write;

    #[test]
    fn duplicate_belongs_to_the_other_process() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (socket, _) = listener.accept().unwrap();
        // This process plays both roles.
        let process = TargetProcess::open(std::process::id()).unwrap();
        let remote = process.duplicate(socket.as_socket()).unwrap();
        let own = super::super::duplicate_raw_handle(remote.value() as usize as RawHandle).unwrap();
        drop((remote, socket));
        let mut own = std::net::TcpStream::from(into_socket(own).unwrap());
        own.write_all(b"x").unwrap();
        peer.read_exact(&mut [0]).unwrap();
        // No duplicate is left.
        drop(own);
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    }

    #[test]
    fn other_handles_are_not_sockets() {
        let file = std::fs::File::open(std::env::current_exe().unwrap()).unwrap();
        as_socket(&file).unwrap_err();
        into_socket(file.into()).unwrap_err();
    }
}

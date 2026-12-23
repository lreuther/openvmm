// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Sends memory that can change during the system call.
//!
//! The guest can write to its memory at any time, so Rust code must not create
//! a `&[u8]` for it. This module passes only pointers to the kernel, which
//! copies the data. It contains all `unsafe` code of the crate.

// UNSAFETY: Passing pointers to guest memory to the socket functions.
#![expect(unsafe_code)]

use guestmem::AccessType;
use guestmem::GuestMemory;
use guestmem::GuestMemoryError;
use guestmem::LockedRange;
use guestmem::LockedRangeImpl;
use guestmem::ranges::PagedRange;
use smallvec::SmallVec;
use socket2::Socket;
use std::io;
use std::marker::PhantomData;
use std::sync::atomic::AtomicU8;

/// The type of the operating system for a part of a vectored send.
#[cfg(unix)]
type RawSlice = libc::iovec;
#[cfg(windows)]
type RawSlice = windows_sys::Win32::Networking::WinSock::WSABUF;

/// Memory to send. Its content can change at any time.
///
/// Invariant: `raw` describes memory that stays mapped for `'a`.
#[derive(Copy, Clone)]
#[repr(transparent)]
pub(crate) struct SendSlice<'a> {
    raw: RawSlice,
    _memory: PhantomData<&'a [AtomicU8]>,
}

impl<'a> SendSlice<'a> {
    /// Panics on Windows if `len` is 4 GiB or more.
    fn new(address: *const u8, len: usize) -> Self {
        // The kernel only reads the memory, although the types have a mutable
        // pointer.
        let raw = cfg_select! {
            unix => RawSlice {
                iov_base: address.cast_mut().cast(),
                iov_len: len,
            },
            windows => RawSlice {
                buf: address.cast_mut(),
                len: len.try_into().expect("a slice is smaller than 4 GiB"),
            },
        };
        Self {
            raw,
            _memory: PhantomData,
        }
    }

    pub fn from_bytes(bytes: &'a [u8]) -> Self {
        Self::new(bytes.as_ptr(), bytes.len())
    }

    fn from_shared(bytes: &'a [AtomicU8]) -> Self {
        Self::new(bytes.as_ptr().cast(), bytes.len())
    }
}

/// Sends as many bytes of `slices` as the socket accepts now. Returns their
/// number.
pub(crate) fn send(socket: &Socket, slices: &[SendSlice<'_>]) -> io::Result<usize> {
    // `SendSlice` is a transparent wrapper of the type that the functions need.
    let buffers = slices.as_ptr().cast::<RawSlice>().cast_mut();
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;

        // Without the flag, a closed connection can end the process.
        let flags = cfg_select! {
            target_os = "linux" => libc::MSG_NOSIGNAL,
            _ => 0,
        };
        // SAFETY: a zeroed `msghdr` is valid, and describes an empty message.
        let mut message = unsafe { std::mem::zeroed::<libc::msghdr>() };
        message.msg_iov = buffers;
        message.msg_iovlen = slices.len() as _;
        // SAFETY: `message` refers to an array of `slices.len()` valid
        // `iovec`s. By the invariant of `SendSlice`, their memory is mapped
        // during the call. The kernel only reads it, and accepts that it
        // changes.
        let n = unsafe { libc::sendmsg(socket.as_raw_fd(), &message, flags) };
        usize::try_from(n).map_err(|_| io::Error::last_os_error())
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawSocket;
        use windows_sys::Win32::Networking::WinSock;

        let mut sent = 0;
        // SAFETY: `buffers` is an array of `slices.len()` valid `WSABUF`s. By
        // the invariant of `SendSlice`, their memory is mapped during the call.
        // Without an `OVERLAPPED` structure, the socket does not use it later.
        // It only reads the memory, and accepts that it changes.
        let result = unsafe {
            WinSock::WSASend(
                socket.as_raw_socket() as _,
                buffers,
                slices.len() as u32,
                &mut sent,
                0,
                std::ptr::null_mut(),
                None,
            )
        };
        if result == WinSock::SOCKET_ERROR {
            return Err(io::Error::last_os_error());
        }
        Ok(sent as usize)
    }
}

/// Guest memory that stays mapped as long as the value exists.
pub(crate) struct LockedGuestMemory<'a>(LockedRangeImpl<'a, LockedSlices<'a>>);

struct LockedSlices<'a>(SmallVec<[SendSlice<'a>; 16]>);

// SAFETY: `LockedGuestMemory::slices` is the only access to the slices, and it
// limits their lifetime to the one of the lock.
unsafe impl<'a> LockedRange<'a> for LockedSlices<'a> {
    fn push_sub_range(&mut self, sub_range: &'a [AtomicU8]) {
        self.0.push(SendSlice::from_shared(sub_range));
    }
}

impl<'a> LockedGuestMemory<'a> {
    pub fn new(memory: &'a GuestMemory, range: PagedRange<'_>) -> Result<Self, GuestMemoryError> {
        memory
            .lock_range(AccessType::Read, range, LockedSlices(SmallVec::new()))
            .map(Self)
    }

    /// Returns the contiguous parts of the range.
    pub fn slices(&self) -> &[SendSlice<'_>] {
        &self.0.get().0
    }
}

#[cfg(test)]
impl SendSlice<'_> {
    /// Returns a copy of the content.
    pub fn to_vec(self) -> Vec<u8> {
        let (address, len) = cfg_select! {
            unix => (self.raw.iov_base.cast::<AtomicU8>(), self.raw.iov_len),
            windows => (self.raw.buf.cast::<AtomicU8>(), self.raw.len as usize),
        };
        (0..len)
            .map(|i| {
                // SAFETY: by the invariant of the type, the memory is mapped.
                // A relaxed atomic access also permits concurrent writes.
                unsafe { &*address.add(i) }.load(std::sync::atomic::Ordering::Relaxed)
            })
            .collect()
    }
}

#[cfg(test)]
pub(crate) mod test_memory {
    use super::*;
    use guestmem::AlignedHeapMemory;
    use guestmem::GuestMemoryAccess;
    use guestmem::GuestMemoryBackingError;
    use std::ptr::NonNull;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    struct TestMemory {
        heap: AlignedHeapMemory,
        lockable: bool,
        locked_pages: Arc<AtomicUsize>,
    }

    /// Returns guest memory, and the number of its pages that are locked.
    pub fn allocate(size: usize, lockable: bool) -> (GuestMemory, Arc<AtomicUsize>) {
        let locked_pages = Arc::new(AtomicUsize::new(0));
        let memory = TestMemory {
            heap: AlignedHeapMemory::new(size),
            lockable,
            locked_pages: locked_pages.clone(),
        };
        (GuestMemory::new("test", memory), locked_pages)
    }

    // SAFETY: the heap memory has the reported size, and exists as long as the
    // value.
    unsafe impl GuestMemoryAccess for TestMemory {
        fn mapping(&self) -> Option<NonNull<u8>> {
            self.heap.mapping()
        }

        fn max_address(&self) -> u64 {
            self.heap.max_address()
        }

        fn supports_kernel_lock(&self) -> bool {
            self.lockable
        }

        fn lock_kernel_gpns(&self, gpns: &[u64]) -> Result<bool, GuestMemoryBackingError> {
            self.locked_pages.fetch_add(gpns.len(), Ordering::Relaxed);
            Ok(true)
        }

        fn unlock_gpns(&self, gpns: &[u64]) {
            self.locked_pages.fetch_sub(gpns.len(), Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use socket2::Domain;
    use socket2::Type;
    use std::io::Read;
    use std::net::Ipv4Addr;
    use test_with_tracing::test;

    fn connect() -> (Socket, Socket) {
        let socket = || Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        let (listener, client) = (socket(), socket());
        let address = std::net::SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        listener.bind(&address.into()).unwrap();
        listener.listen(1).unwrap();
        client.connect(&listener.local_addr().unwrap()).unwrap();
        (client, listener.accept().unwrap().0)
    }

    #[test]
    fn sends_locked_guest_memory() {
        let memory = GuestMemory::allocate(0x10000);
        let content: Vec<_> = (0..0x10000).map(|i| (i % 251) as u8).collect();
        memory.write_at(0, &content).unwrap();
        let range = PagedRange::new(100, 3 * 4096 - 200, &[4, 5, 9]).unwrap();
        let locked = LockedGuestMemory::new(&memory, range).unwrap();
        // The first two pages are contiguous.
        assert_eq!(locked.slices().len(), 2);
        let mut slices = vec![SendSlice::from_bytes(b"head")];
        slices.extend_from_slice(locked.slices());

        let (client, mut server) = connect();
        let n = send(&client, &slices).unwrap();
        drop(client);
        let mut received = Vec::new();
        server.read_to_end(&mut received).unwrap();
        let expected = [
            b"head".as_slice(),
            &content[4 * 4096 + 100..6 * 4096],
            &content[9 * 4096..10 * 4096 - 100],
        ]
        .concat();
        assert_eq!(n, expected.len());
        assert_eq!(received, expected);
    }

    #[test]
    fn a_closed_connection_is_an_error() {
        let (client, server) = connect();
        drop(server);
        // The first calls can succeed until the peer resets the connection.
        let result = (0..1000).find_map(|_| {
            std::thread::sleep(std::time::Duration::from_millis(1));
            send(&client, &[SendSlice::from_bytes(b"x")]).err()
        });
        assert!(result.is_some());
    }

    #[test]
    fn a_full_socket_does_not_block() {
        let (client, _server) = connect();
        client.set_nonblocking(true).unwrap();
        let content = vec![0; 1024 * 1024];
        let error = std::iter::repeat_with(|| send(&client, &[SendSlice::from_bytes(&content)]))
            .find_map(Result::err)
            .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    }
}

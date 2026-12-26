// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Lets a process on Linux decide when an access to its memory continues.
//!
//! This only covers shared memory with two mappings. An access through the
//! registered mapping waits in the kernel until a thread of the process opens the
//! page. The content is written through the other mapping, so a page opens only
//! with its complete content.
//!
//! The kernel lets accesses by system calls and by KVM wait, too, if the object was
//! created from [`Device`].
//!
//! If a [`Userfaultfd`] is dropped, all waiting accesses continue with whatever the
//! memory contains.

#![cfg(target_os = "linux")]
// UNSAFETY: ioctls, and the ownership of the file descriptors that they return.
#![expect(unsafe_code)]

use std::fs::File;
use std::io;
use std::os::fd::AsFd;
use std::os::fd::AsRawFd;
use std::os::fd::BorrowedFd;
use std::os::fd::FromRawFd;
use std::os::fd::OwnedFd;
use thiserror::Error;

/// The definitions of `linux/userfaultfd.h`.
mod ioctl {
    use nix::ioctl_read;
    use nix::ioctl_readwrite;
    use nix::request_code_none;

    const UFFDIO: u8 = 0xaa;
    pub const API: u64 = 0xaa;

    pub const FEATURE_MISSING_SHMEM: u64 = 1 << 5;
    pub const FEATURE_MINOR_SHMEM: u64 = 1 << 10;
    pub const FEATURE_POISON: u64 = 1 << 14;

    pub const REGISTER_MODE_MISSING: u64 = 1 << 0;
    pub const REGISTER_MODE_MINOR: u64 = 1 << 2;

    pub const EVENT_PAGEFAULT: u8 = 0x12;

    pub const USERFAULTFD_IOC_NEW: libc::c_ulong = request_code_none!(UFFDIO, 0x00);

    #[repr(C)]
    #[derive(Debug, Copy, Clone, Default)]
    pub struct UffdioApi {
        pub api: u64,
        pub features: u64,
        pub ioctls: u64,
    }

    #[repr(C)]
    #[derive(Debug, Copy, Clone, Default)]
    pub struct UffdioRange {
        pub start: u64,
        pub len: u64,
    }

    #[repr(C)]
    #[derive(Debug, Copy, Clone, Default)]
    pub struct UffdioRegister {
        pub range: UffdioRange,
        pub mode: u64,
        pub ioctls: u64,
    }

    /// `uffdio_continue` and `uffdio_poison` have the same fields.
    #[repr(C)]
    #[derive(Debug, Copy, Clone, Default)]
    pub struct UffdioUpdate {
        pub range: UffdioRange,
        pub mode: u64,
        /// The number of bytes, or a negative error.
        pub done: i64,
    }

    /// `uffd_msg` for a page fault.
    #[repr(C)]
    #[derive(Debug, Copy, Clone, Default)]
    pub struct UffdMsg {
        pub event: u8,
        pub reserved: [u8; 7],
        pub flags: u64,
        pub address: u64,
        pub thread: u32,
        pub padding: u32,
    }

    const _: () = assert!(size_of::<UffdMsg>() == 32);

    ioctl_readwrite!(uffdio_api, UFFDIO, 0x3f, UffdioApi);
    ioctl_readwrite!(uffdio_register, UFFDIO, 0x00, UffdioRegister);
    ioctl_read!(uffdio_unregister, UFFDIO, 0x01, UffdioRange);
    ioctl_read!(uffdio_wake, UFFDIO, 0x02, UffdioRange);
    ioctl_readwrite!(uffdio_continue, UFFDIO, 0x07, UffdioUpdate);
    ioctl_readwrite!(uffdio_poison, UFFDIO, 0x08, UffdioUpdate);
}

/// The features that this crate needs. The last one exists since Linux 6.6.
const FEATURES: u64 =
    ioctl::FEATURE_MISSING_SHMEM | ioctl::FEATURE_MINOR_SHMEM | ioctl::FEATURE_POISON;

/// Why a [`Userfaultfd`] cannot be created.
#[derive(Debug, Error)]
pub enum CreateError {
    /// The device does not exist, or this process has no access to it.
    #[error("failed to open /dev/userfaultfd")]
    Open(#[source] io::Error),
    /// The device did not create an object.
    #[error("failed to create a userfaultfd")]
    Create(#[source] io::Error),
    /// The kernel is too old.
    #[error("the kernel does not support all features, which need Linux 6.6")]
    Features(#[source] io::Error),
}

/// The permission to create a [`Userfaultfd`] that also covers accesses by the
/// kernel. A process can pass it to another one.
#[derive(Debug)]
pub struct Device(File);

impl From<File> for Device {
    fn from(file: File) -> Self {
        Self(file)
    }
}

impl From<Device> for File {
    fn from(device: Device) -> Self {
        device.0
    }
}

impl Device {
    /// Opens the device. This usually needs a permission.
    pub fn open() -> Result<Self, CreateError> {
        let file = File::options()
            .read(true)
            .write(true)
            .open("/dev/userfaultfd");
        Ok(Self(file.map_err(CreateError::Open)?))
    }

    /// Creates an object for the memory of this process.
    pub fn create(&self) -> Result<Userfaultfd, CreateError> {
        let flags = libc::O_CLOEXEC | libc::O_NONBLOCK;
        // SAFETY: the request takes flags instead of a pointer.
        let fd = unsafe { libc::ioctl(self.0.as_raw_fd(), ioctl::USERFAULTFD_IOC_NEW, flags) };
        Userfaultfd::new(fd)
    }
}

/// A page that somebody waits for.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Fault {
    /// The address of the page.
    pub address: usize,
}

/// Decides about the faults in registered memory. It does not block.
///
/// Several threads can use it at the same time.
#[derive(Debug)]
pub struct Userfaultfd(OwnedFd);

impl AsFd for Userfaultfd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

impl Userfaultfd {
    /// Creates an object that needs no permission. An access by the kernel fails
    /// instead of waiting, so this is only useful for tests.
    pub fn new_for_user_mode() -> Result<Self, CreateError> {
        const UFFD_USER_MODE_ONLY: libc::c_int = 1;
        let flags = libc::O_CLOEXEC | libc::O_NONBLOCK | UFFD_USER_MODE_ONLY;
        // SAFETY: the system call only takes flags.
        let fd = unsafe { libc::syscall(libc::SYS_userfaultfd, flags) };
        Self::new(fd as libc::c_int)
    }

    fn new(fd: libc::c_int) -> Result<Self, CreateError> {
        if fd < 0 {
            return Err(CreateError::Create(io::Error::last_os_error()));
        }
        // SAFETY: the kernel just created the file descriptor for this function.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        let mut api = ioctl::UffdioApi {
            api: ioctl::API,
            features: FEATURES,
            ioctls: 0,
        };
        // SAFETY: `api` has the layout that the request expects.
        unsafe { ioctl::uffdio_api(fd.as_raw_fd(), &mut api) }
            .map_err(|error| CreateError::Features(error.into()))?;
        Ok(Self(fd))
    }

    fn fd(&self) -> libc::c_int {
        self.0.as_raw_fd()
    }

    /// Lets each access wait that finds no page in this mapping. The range must be a
    /// mapping of shared memory. Pages that are already mapped are not affected.
    ///
    /// # Safety
    /// The caller must own the mapping. Threads that access it can wait forever,
    /// until somebody opens or poisons their pages.
    pub unsafe fn register(&self, address: usize, len: usize) -> io::Result<()> {
        let mut register = ioctl::UffdioRegister {
            range: range(address, len),
            // The first mode is for pages that the memory object does not contain yet.
            mode: ioctl::REGISTER_MODE_MISSING | ioctl::REGISTER_MODE_MINOR,
            ioctls: 0,
        };
        // SAFETY: `register` has the layout that the request expects, and the caller
        // owns the mapping.
        unsafe { ioctl::uffdio_register(self.fd(), &mut register) }?;
        Ok(())
    }

    /// Lets the kernel handle the range as usual, and wakes all of its waiters. They
    /// see what the memory contains now.
    pub fn unregister(&self, address: usize, len: usize) -> io::Result<()> {
        let mut range = range(address, len);
        // SAFETY: `range` has the layout that the request expects. This only changes
        // memory that was registered.
        unsafe { ioctl::uffdio_unregister(self.fd(), &mut range) }?;
        // The kernel wakes the waiters before it excludes new page faults, so an access
        // can start to wait between these steps. Linux 6.18 still does this.
        self.wake(address, len)
    }

    /// Wakes the waiters of a range. They repeat their accesses, and wait again if
    /// the page is not open.
    pub fn wake(&self, address: usize, len: usize) -> io::Result<()> {
        let mut range = range(address, len);
        // SAFETY: `range` has the layout that the request expects.
        unsafe { ioctl::uffdio_wake(self.fd(), &mut range) }?;
        Ok(())
    }

    /// Opens all pages of a range, and wakes their waiters. Has no effect on pages
    /// that are open.
    ///
    /// WARNING: this also opens pages that are poisoned, and shows their content. The
    /// caller must know that each page of the range is current.
    ///
    /// Fails with `EFAULT` if the memory object does not contain a page.
    pub fn open(&self, address: usize, len: usize) -> io::Result<()> {
        self.update(address, len, |fd, update| {
            // SAFETY: `update` has the layout that the request expects. This only
            // changes memory that was registered.
            unsafe { ioctl::uffdio_continue(fd, update) }
        })
    }

    /// Lets each access to a page fail that is not open: a thread gets `SIGBUS`, and
    /// a system call returns `EFAULT`. Wakes the waiters.
    pub fn poison(&self, address: usize, len: usize) -> io::Result<()> {
        self.update(address, len, |fd, update| {
            // SAFETY: as for `open`.
            unsafe { ioctl::uffdio_poison(fd, update) }
        })
    }

    /// Repeats a request until it has processed the complete range.
    fn update(
        &self,
        address: usize,
        len: usize,
        request: impl Fn(libc::c_int, &mut ioctl::UffdioUpdate) -> nix::Result<libc::c_int>,
    ) -> io::Result<()> {
        // SAFETY: this only returns a number.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
        let end = address + len;
        let mut next = address;
        while next < end {
            let mut update = ioctl::UffdioUpdate {
                range: range(next, end - next),
                ..Default::default()
            };
            match request(self.fd(), &mut update) {
                Ok(_) => break,
                // The request stopped in front of a page that it does not change, or
                // the mapping of the process is changing.
                Err(nix::errno::Errno::EAGAIN) => next += usize::try_from(update.done).unwrap_or(0),
                Err(nix::errno::Errno::EEXIST) => {
                    // The request only wakes the waiters of pages that it changes.
                    self.wake(next, page_size)?;
                    next += page_size;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// Returns the next faults, or nothing if there are none. An access can cause
    /// several ones, e.g. after a signal.
    ///
    /// The caller can wait with `poll` until there are some.
    pub fn read(&self, faults: &mut Vec<Fault>) -> io::Result<()> {
        let mut messages = [ioctl::UffdMsg::default(); 64];
        // SAFETY: the buffer is valid for writes of its size, and each value of its
        // bytes is a valid message.
        let len = unsafe {
            libc::read(
                self.fd(),
                messages.as_mut_ptr().cast(),
                size_of_val(&messages),
            )
        };
        if len < 0 {
            let error = io::Error::last_os_error();
            return match error.kind() {
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted => Ok(()),
                _ => Err(error),
            };
        }
        let count = len as usize / size_of::<ioctl::UffdMsg>();
        let messages = messages[..count].iter();
        faults.extend(
            messages
                .filter(|message| message.event == ioctl::EVENT_PAGEFAULT)
                .map(|message| Fault {
                    address: message.address as usize,
                }),
        );
        Ok(())
    }
}

fn range(address: usize, len: usize) -> ioctl::UffdioRange {
    ioctl::UffdioRange {
        start: address as u64,
        len: len as u64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sparse_mmap::SparseMapping;
    use sparse_mmap::alloc_shared_memory;
    use std::sync::atomic::AtomicU8;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use std::time::Instant;
    use test_with_tracing::test;

    const PAGE: usize = 4096;
    const PAGES: usize = 16;

    /// Shared memory with a mapping for accesses, and one for the content.
    struct Memory {
        guest: SparseMapping,
        content: SparseMapping,
        uffd: Userfaultfd,
    }

    impl Memory {
        fn new() -> Self {
            let file = alloc_shared_memory(PAGES * PAGE, "test").unwrap();
            let map = || {
                let mapping = SparseMapping::new(PAGES * PAGE).unwrap();
                mapping.map_file(0, PAGES * PAGE, &file, 0, true).unwrap();
                mapping
            };
            let (guest, content) = (map(), map());
            let uffd = Userfaultfd::new_for_user_mode().unwrap();
            for page in 0..PAGES {
                content.write_at(page * PAGE, &[1]).unwrap();
            }
            // SAFETY: this owns the mapping, and all tests open the pages that they
            // access.
            unsafe { uffd.register(guest.as_ptr() as usize, PAGES * PAGE) }.unwrap();
            Self {
                guest,
                content,
                uffd,
            }
        }

        fn address(&self, page: usize) -> usize {
            self.guest.as_ptr() as usize + page * PAGE
        }

        fn wait_for_fault(&self) -> usize {
            let start = Instant::now();
            let mut faults = Vec::new();
            while faults.is_empty() {
                assert!(start.elapsed() < Duration::from_secs(5), "no fault");
                self.uffd.read(&mut faults).unwrap();
                std::thread::yield_now();
            }
            assert_eq!(faults.len(), 1);
            (faults[0].address - self.address(0)) / PAGE
        }

        fn read(&self, page: usize) -> Option<u8> {
            let mut data = [0];
            let result = self.guest.read_at(page * PAGE, &mut data);
            result.ok().map(|()| data[0])
        }
    }

    #[test]
    fn access_waits_for_the_content() {
        let memory = Memory::new();
        std::thread::scope(|scope| {
            let access = scope.spawn(|| memory.read(3));
            assert_eq!(memory.wait_for_fault(), 3);
            // A wake alone does not open the page.
            memory.uffd.wake(memory.address(3), PAGE).unwrap();
            assert_eq!(memory.wait_for_fault(), 3);
            memory.content.write_at(3 * PAGE, &[2]).unwrap();
            memory.uffd.open(memory.address(3), PAGE).unwrap();
            assert_eq!(access.join().unwrap(), Some(2));
        });
    }

    /// Open pages in the range do not stop the request, and stay as they are.
    #[test]
    fn range_with_open_pages_opens() {
        let memory = Memory::new();
        for page in [0, 5, 6, PAGES - 1] {
            memory.uffd.open(memory.address(page), PAGE).unwrap();
            memory.guest.write_at(page * PAGE, &[7]).unwrap();
        }
        memory.uffd.open(memory.address(0), PAGES * PAGE).unwrap();
        let content = (0..PAGES).map(|page| memory.read(page).unwrap());
        let expected = (0..PAGES).map(|page| match page {
            0 | 5 | 6 | 15 => 7,
            _ => 1,
        });
        assert!(content.eq(expected));
    }

    #[test]
    fn poisoned_page_never_shows_its_content() {
        let memory = Memory::new();
        memory.uffd.open(memory.address(2), PAGE).unwrap();
        std::thread::scope(|scope| {
            let access = scope.spawn(|| memory.read(1));
            assert_eq!(memory.wait_for_fault(), 1);
            memory.uffd.poison(memory.address(0), 4 * PAGE).unwrap();
            assert_eq!(access.join().unwrap(), None);
        });
        assert_eq!(memory.read(2), Some(1));
        assert_eq!(memory.read(3), None);
        // The kernel does not protect a poisoned page against its owner.
        memory.uffd.open(memory.address(3), PAGE).unwrap();
        assert_eq!(memory.read(3), Some(1));
    }

    /// Several threads wait for one page, and another thread opens it at the same
    /// time as they fault.
    #[test]
    fn no_waiter_is_forgotten() {
        for _ in 0..200 {
            let memory = Memory::new();
            let started = AtomicU8::new(0);
            std::thread::scope(|scope| {
                let accesses = [(); 4].map(|()| {
                    scope.spawn(|| {
                        started.fetch_add(1, Ordering::Relaxed);
                        memory.read(1)
                    })
                });
                while started.load(Ordering::Relaxed) < 2 {
                    std::hint::spin_loop();
                }
                for _ in 0..2 {
                    memory.uffd.open(memory.address(0), 2 * PAGE).unwrap();
                }
                for access in accesses {
                    assert_eq!(access.join().unwrap(), Some(1));
                }
            });
        }
    }

    #[test]
    fn unregistered_range_needs_no_help() {
        let memory = Memory::new();
        memory
            .uffd
            .unregister(memory.address(0), PAGES * PAGE)
            .unwrap();
        assert_eq!(memory.read(9), Some(1));
    }
}

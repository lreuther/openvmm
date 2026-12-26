// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The guest view on Linux.
//!
//! An access to a page that is not open waits in the kernel. This is the same for
//! the processors, for the threads of this process, and for the kernel itself. The
//! fault reader learns of it, and opens the page or requests it.

use super::Access;
use super::Core;
use super::GuestView;
use crate::mapping_manager::VaMapper;
use memory_range::MemoryRange;
use pal_event::Event;
use parking_lot::RwLock;
use std::io;
use std::os::fd::AsFd;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::sync::Weak;
use std::thread::JoinHandle;
use userfaultfd::Userfaultfd;

pub(crate) struct View {
    /// `None` after all memory is released. Then nobody waits any more.
    uffd: RwLock<Option<Arc<Userfaultfd>>>,
    /// The host address of the first guest page. The owner of the mapping also owns
    /// this object.
    base: usize,
    guest: Weak<VaMapper>,
    /// Only exists until all pages are present.
    install: Weak<VaMapper>,
    /// Where the kernel can use huge pages afterwards.
    huge_pages: Vec<MemoryRange>,
}

impl View {
    /// Closes the mapping of all RAM. Nobody may have used it.
    pub fn close(
        uffd: Userfaultfd,
        guest: &Arc<VaMapper>,
        install: &Arc<VaMapper>,
        ram: &[MemoryRange],
        huge_pages: Vec<MemoryRange>,
    ) -> io::Result<Self> {
        let base = guest.as_ptr() as usize;
        for &range in ram {
            // To use a huge page, the kernel removes the page tables of all mappings, and
            // with them the information that a page is poisoned.
            guest.allow_huge_pages(range, false)?;
            install.allow_huge_pages(range, false)?;
            // Pages that are mapped already would not fault.
            guest.decommit(range)?;
            let address = base + range.start() as usize;
            // SAFETY: the mapper owns the mapping. All accesses go through `trycopy`,
            // the kernel, or a lock whose creation does. They wait until the owner of
            // the missing pages opens or poisons the page.
            unsafe { uffd.register(address, range.len() as usize) }?;
        }
        Ok(Self {
            uffd: RwLock::new(Some(Arc::new(uffd))),
            base,
            guest: Arc::downgrade(guest),
            install: Arc::downgrade(install),
            huge_pages,
        })
    }

    fn address(&self, range: MemoryRange) -> (usize, usize) {
        (self.base + range.start() as usize, range.len() as usize)
    }

    /// Runs `change` on the host address and the size of the range, unless nobody can
    /// wait for it any more.
    fn change(
        &self,
        range: MemoryRange,
        change: impl FnOnce(&Userfaultfd, usize, usize) -> io::Result<()>,
    ) -> io::Result<()> {
        match &*self.uffd.read() {
            Some(uffd) => {
                let (address, len) = self.address(range);
                change(uffd, address, len)
            }
            None => Ok(()),
        }
    }

    fn unregister(&self, range: MemoryRange) -> io::Result<()> {
        self.change(range, |uffd, address, len| uffd.unregister(address, len))
    }

    /// Returns a function that starts the thread that handles the faults.
    pub fn reader(&self) -> impl FnOnce(Arc<Core>) -> io::Result<FaultReader> + use<> {
        let uffd = self.uffd.read().clone().expect("the memory is closed");
        let base = self.base;
        move |core| {
            let stop = Arc::new(Event::new());
            let thread = std::thread::Builder::new()
                .name("missing-pages".into())
                .spawn({
                    let stop = stop.clone();
                    move || read_faults(&uffd, base, &core, &stop)
                })?;
            Ok(FaultReader {
                stop,
                thread: Some(thread),
            })
        }
    }
}

impl GuestView for View {
    fn activated(&self, ram: &[MemoryRange]) -> io::Result<()> {
        // An access that came too early waits, although its event is processed.
        for &range in ram {
            self.change(range, |uffd, address, len| uffd.wake(address, len))?;
        }
        Ok(())
    }

    fn open(&self, range: MemoryRange) -> io::Result<()> {
        self.change(range, |uffd, address, len| {
            match uffd.open(address, len) {
                // The memory object has a hole. Such a page is present, and contains
                // zeros.
                Err(error) if error.raw_os_error() == Some(libc::EFAULT) => {
                    let install = self.install.upgrade();
                    install.ok_or(error)?.populate(range)?;
                    uffd.open(address, len)
                }
                result => result,
            }
        })
    }

    fn release(&self, range: MemoryRange) -> io::Result<()> {
        self.unregister(range)?;
        if let Some(guest) = self.guest.upgrade() {
            for huge in &self.huge_pages {
                let huge = huge.intersection(&range);
                if !huge.is_empty() {
                    guest.allow_huge_pages(huge, true)?;
                }
            }
        }
        Ok(())
    }

    fn poison(&self, range: MemoryRange) -> io::Result<()> {
        self.change(range, |uffd, address, len| uffd.poison(address, len))
    }

    fn abandoned(&self, ram: &[MemoryRange]) -> io::Result<()> {
        // This keeps the information that a page is poisoned.
        let result = ram.iter().try_for_each(|&range| self.unregister(range));
        *self.uffd.write() = None;
        result
    }

    fn all_released(&self) {
        // The thread that handles the faults closes the descriptor when it ends.
        *self.uffd.write() = None;
    }
}

/// The thread that handles the faults. Dropping this ends it.
pub(crate) struct FaultReader {
    stop: Arc<Event>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for FaultReader {
    fn drop(&mut self) {
        self.stop.signal();
        let result = self.thread.take().expect("only dropped once").join();
        if result.is_err() {
            tracing::error!("the handler of the missing pages failed");
        }
    }
}

/// This must not use the guest view, or wait for anything except for events.
fn read_faults(uffd: &Userfaultfd, base: usize, core: &Core, stop: &Event) {
    let mut faults = Vec::new();
    loop {
        let mut poll =
            [uffd.as_fd().as_raw_fd(), stop.as_fd().as_raw_fd()].map(|fd| libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            });
        // SAFETY: the array is valid for this call.
        let result = unsafe { libc::poll(poll.as_mut_ptr(), poll.len() as libc::nfds_t, -1) };
        if result < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            panic!("cannot wait for page faults: {error}");
        }
        if poll[1].revents != 0 {
            return;
        }
        faults.clear();
        if let Err(error) = uffd.read(&mut faults) {
            // Nobody else can wake the accessors.
            panic!("cannot read page faults: {error}");
        }
        for fault in &faults {
            let gpa = (fault.address - base) as u64;
            match core.access(gpa) {
                // The kernel lets the access wait. A repeated event has no effect.
                Some(Ok(Access::Retry | Access::Wait)) => {}
                Some(Ok(Access::Fail)) => {
                    tracelimit::warn_ratelimited!(
                        gpa,
                        "guest memory is used too early or too late"
                    );
                    if let Err(error) = core.end_wait_for_lost_page(gpa) {
                        tracelimit::error_ratelimited!(
                            gpa,
                            error = &error as &dyn std::error::Error,
                            "an access to lost guest memory waits forever"
                        );
                    }
                }
                Some(Err(error)) => {
                    tracelimit::error_ratelimited!(
                        gpa,
                        error = &error as &dyn std::error::Error,
                        "an access to guest memory cannot continue"
                    );
                }
                None => unreachable!("only RAM is registered"),
            }
        }
    }
}

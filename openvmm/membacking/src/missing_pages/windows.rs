// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The guest view on Windows.
//!
//! A page is closed if nobody has access to it. Windows does not let an access wait.
//! So a processor exits to this process, and a thread gets an exception. Both then
//! wait for the page in user mode, and repeat the access.
//!
//! A system call with a closed page fails. This is no problem, because each caller
//! locks the memory before. The lock waits for its pages, and they stay open.

use super::GuestView;
use crate::mapping_manager::VaMapper;
use memory_range::MemoryRange;
use std::io;
use std::sync::Weak;
use windows_sys::Win32::System::Memory::PAGE_NOACCESS;
use windows_sys::Win32::System::Memory::PAGE_READWRITE;

/// The mapper owns this object.
pub(crate) struct View(Weak<VaMapper>);

impl View {
    /// Closes the mapping of all RAM. Nobody may have used it.
    pub fn close(guest: Weak<VaMapper>, ram: &[MemoryRange]) -> io::Result<Self> {
        let mapper = guest.upgrade().expect("the caller owns the mapping");
        for &range in ram {
            // From now on, only this object changes the access to the RAM.
            mapper.end_soft_large_pages(range);
            mapper.protect(range, PAGE_NOACCESS)?;
        }
        Ok(Self(guest))
    }
}

impl GuestView for View {
    fn open(&self, range: MemoryRange) -> io::Result<()> {
        match self.0.upgrade() {
            Some(guest) => guest.protect(range, PAGE_READWRITE),
            // Nobody can access the memory any more.
            None => Ok(()),
        }
    }

    fn release(&self, range: MemoryRange) -> io::Result<()> {
        self.open(range)
    }

    /// The page stays closed, and the waiters ask for the state.
    fn poison(&self, _range: MemoryRange) -> io::Result<()> {
        Ok(())
    }
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The guest memory of the tests.

use guestmem::GuestMemory;
use memory_range::MemoryRange;
use std::sync::Arc;

pub struct TestMemory {
    memory: GuestMemory,
}

impl TestMemory {
    pub fn new(ram: &[MemoryRange]) -> Arc<Self> {
        let end = ram.last().unwrap().end();
        Arc::new(Self {
            memory: GuestMemory::allocate(end as usize),
        })
    }

    pub fn guest_memory(&self) -> &GuestMemory {
        &self.memory
    }

    /// Changes a page.
    pub fn write(&self, gpa: u64, value: u64) {
        self.memory.write_plain(gpa, &value).unwrap();
    }
}

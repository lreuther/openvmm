// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Common parts of the backends that find changed guest memory. See
//! [`virt::dirty_tracking`].

#![forbid(unsafe_code)]

mod bitmap;
mod hierarchy;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
#[cfg(test)]
mod tests;

pub use bitmap::AtomicBitmap;
pub use hierarchy::AccessStateSource;
pub use hierarchy::HierarchicalTracking;
pub use hierarchy::MAX_RANGES;
pub use hierarchy::Query;
pub use hierarchy::QueryMode;
pub use hierarchy::QueryResult;
pub use hierarchy::RangeSize;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use virt::dirty_tracking::DirtyTrackingError;

/// Makes sure that the tracking has only one user, who knows when the VM ends. A
/// partition has one of these.
#[derive(Debug, Clone, Default)]
pub struct SingleUser(Arc<State>);

#[derive(Debug, Default)]
struct State {
    used: AtomicBool,
    vm_ends: AtomicBool,
}

/// The permission to track changes, until this is dropped.
#[derive(Debug)]
pub struct Usage(Arc<State>);

impl SingleUser {
    /// Fails if there is another user.
    pub fn acquire(&self) -> Result<Usage, DirtyTrackingError> {
        match self.0.used.swap(true, Ordering::Acquire) {
            true => Err(DirtyTrackingError::InUse),
            false => Ok(Usage(self.0.clone())),
        }
    }

    /// Implements [`virt::dirty_tracking::DirtyTracking::vm_ends`].
    pub fn vm_ends(&self) {
        self.0.vm_ends.store(true, Ordering::Relaxed);
    }
}

impl Usage {
    /// Fails if the VM ends.
    pub fn check_vm(&self) -> Result<(), DirtyTrackingError> {
        match self.0.vm_ends.load(Ordering::Relaxed) {
            true => Err(DirtyTrackingError::VmEnds),
            false => Ok(()),
        }
    }
}

impl Drop for Usage {
    fn drop(&mut self) {
        self.0.used.store(false, Ordering::Release);
    }
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! What the orchestration needs from the VM, and from its owner.

use virt::dirty_tracking::Estimate;

/// What a pass has to do.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub struct PassEstimate {
    /// The changes by the VM.
    pub hypervisor: Estimate,
    /// The pages that changed for another reason, or that were never sent.
    pub marked_pages: u64,
    /// The pages that are locked for writing, which only the final pass sends.
    pub held_pages: u64,
}

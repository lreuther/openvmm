// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Moves the state units. Each unit has its own task and its own channel.

/// What a unit did.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum UnitStep {
    /// The source has stopped the unit.
    Stopped,
    /// The state of the unit is final.
    Saved,
    /// The unit has no external resources any more.
    Released,
    /// The unit has the state that it needs after the attempt.
    Returned,
    /// The destination has restored the unit.
    Restored,
    /// The unit has its external resources, and can start.
    Attached,
    /// The unit runs.
    Started,
}

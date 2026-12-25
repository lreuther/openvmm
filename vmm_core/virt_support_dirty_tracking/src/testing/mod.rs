// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for the backends that find changed memory, and simulated memory for the
//! tests of their users.

mod race;
mod simulation;

pub use race::DeliberateError;
pub use race::RaceTest;
pub use race::Violations;
pub use simulation::Failure;
pub use simulation::SimulatedMemory;

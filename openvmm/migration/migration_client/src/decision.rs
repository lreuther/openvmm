// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! What the client does with the VM on the source after the transfer.
//!
//! After the source is ready for the ownership transfer, it never continues the
//! VM by itself. OpenVMM cannot know whether the VM runs on the other node, so
//! the client decides. A wrong decision runs the VM twice, or loses it.

use openvmm_ttrpc_vmservice as vmservice;
use serde::Deserialize;
use serde::Serialize;
use vmservice::MigrationPhase;

/// What happened on the destination.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    /// The VM is on the destination now.
    Moved,
    /// The VM never ran on the destination, and cannot run there any more.
    NeverRan {
        /// Why it did not run.
        error: String,
    },
    /// The VM may have run on the destination.
    Unknown {
        /// Why this is unknown.
        error: String,
    },
    /// The VM ran on the destination, and cannot continue on any node.
    Lost {
        /// Why it cannot continue.
        error: String,
    },
}

/// What to do with the VM on the source.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Nothing. The source continues the VM, or lost it.
    Nothing,
    /// Stop it. It is on the destination, or lost.
    Stop,
    /// Run it. It never ran on the destination, and cannot run there any more.
    Resume,
    /// Keep it stopped. An operator must find out whether it ran on the
    /// destination.
    AskOperator,
}

impl Decision {
    /// Decides with the status of the source after the transfer ended, and with
    /// what the client knows about the destination.
    ///
    /// The result and the error in the status do not matter: a source that
    /// reports a failure can have a destination that runs the VM, if only the
    /// last confirmation was lost.
    pub fn new(source: &vmservice::MigrationStatus, destination: Option<&Outcome>) -> Self {
        if source.phase() != MigrationPhase::AwaitingFinalize {
            return Self::Nothing;
        }
        match destination {
            Some(Outcome::Moved | Outcome::Lost { .. }) => Self::Stop,
            Some(Outcome::NeverRan { .. }) => Self::Resume,
            Some(Outcome::Unknown { .. }) | None => Self::AskOperator,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;
    use vmservice::MigrationResult;

    #[test]
    fn source_is_resumed_only_with_proof() {
        let error = String::new;
        let moved = Outcome::Moved;
        let never_ran = Outcome::NeverRan { error: error() };
        let unknown = Outcome::Unknown { error: error() };
        let lost = Outcome::Lost { error: error() };
        for (destination, expected) in [
            (Some(&moved), Decision::Stop),
            (Some(&never_ran), Decision::Resume),
            (Some(&unknown), Decision::AskOperator),
            (Some(&lost), Decision::Stop),
            (None, Decision::AskOperator),
        ] {
            for result in [MigrationResult::Succeeded, MigrationResult::Failed] {
                let mut source = vmservice::MigrationStatus {
                    phase: MigrationPhase::AwaitingFinalize as i32,
                    result: result as i32,
                    ..Default::default()
                };
                assert_eq!(Decision::new(&source, destination), expected);
                source.phase = MigrationPhase::Ended as i32;
                assert_eq!(Decision::new(&source, destination), Decision::Nothing);
            }
        }
    }
}

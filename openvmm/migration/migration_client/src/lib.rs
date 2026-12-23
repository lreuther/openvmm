// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A sample client for the live migration API of OpenVMM.
//!
//! One instance runs on each node. The instances connect to each other,
//! establish the connections for the migration, pass them to OpenVMM, and drive
//! the complete workflow:
//!
//! - [`run`] executes a [command](Cli), like the application does.
//! - [`Vmm`] contains the calls of the API that a migration needs.
//! - [`Decision`] is the most important part of a client: what to do with the VM
//!   on the source when the transfer has ended.
//!
//! The connections are neither authenticated nor encrypted. A client for
//! production must do that before it passes them to OpenVMM.

#![forbid(unsafe_code)]

mod api;
mod cli;
mod decision;
mod link;
mod passing;
mod workflow;

pub use api::CallError;
pub use api::Endpoint;
pub use api::Protocol;
pub use api::StartParameters;
pub use api::Timeouts;
pub use api::Vmm;
pub use api::describe_error;
pub use cli::Cli;
pub use cli::Print;
pub use cli::Verdict;
pub use cli::run;
pub use decision::Decision;
pub use decision::Outcome;
pub use passing::Registration;

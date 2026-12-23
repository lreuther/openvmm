// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Client-facing definitions for the VM worker.

#![expect(missing_docs)]
#![forbid(unsafe_code)]

pub mod config;
pub mod entrypoint;
pub mod migration;
pub mod rpc;
pub mod worker;
